import glob
import gzip
import logging
import os
import re
import time
import urllib.request
from functools import wraps
from io import StringIO

import pandas as pd
import peprs
import requests
from gtars.models import RegionSet
from pephubclient.files_manager import FilesManager
from peprs.const import SAMPLE_RAW_DICT_KEY
from pypiper import PipelineManager

from bedboss.const import (
    BEDMS_REPO_ID,
    CANONICAL_GENOME_DIGESTS,
    MAX_FILE_SIZE_QC,
    MIN_REGION_WIDTH,
    UNDEFINED_REFERENCE_GENOME,
)
from bedboss.exceptions import BedBossException, QualityException
from bedboss.refgenome_validator.main import ReferenceValidator

_LOGGER = logging.getLogger("bedboss")


def standardize_genome_name(
    input_genome: str,
    bedfile: str | RegionSet = None,
    reference_validator: ReferenceValidator = None,
) -> str:
    """
    Standardize user provided genome.

    Args:
        input_genome: User provided genome to standardize.
        bedfile: Path to bed file.
        reference_validator: ReferenceValidator object, if None a new one will be created.

    Returns:
        Standardized genome name.
    """

    if bedfile:
        if not reference_validator:
            reference_validator = ReferenceValidator()
        predicted_genome = reference_validator.predict(bedfile)[0]
        if predicted_genome:
            return predicted_genome

    if not isinstance(input_genome, str):
        input_genome = ""
    input_genome = input_genome.strip().lower()

    # Known assembly aliases -> standardized genome name.
    # TODO: we have to add more genome options and preprocessing of the string
    genome_aliases = {
        "hg38": "hg38",
        "grch38": "hg38",
        "hg19": "hg19",
        "grch37": "hg19",
        "mm10": "mm10",
        "grcm38": "mm10",
        "mm9": "mm9",
        "grcm37": "mm9",
    }

    if input_genome in genome_aliases:
        return genome_aliases[input_genome]

    # GEO often reports decorated strings such as 'mm10 (GRCm38)' or
    # 'Mus musculus mm10'. Tokenize and look for a known alias among the parts.
    for token in re.split(r"[\s()]+", input_genome):
        if token in genome_aliases:
            return genome_aliases[token]

    if len(input_genome) > 10:
        return input_genome
    return UNDEFINED_REFERENCE_GENOME


def download_file(url: str, path: str, no_fail: bool = False) -> None:
    """
    Download file from the url to specific location.

    Args:
        url: URL of the file.
        path: Local path with filename.
        no_fail: If True, do not raise exception if download fails.
    """
    # Download over https, not ftp: NCBI serves the same paths on both, and ftp
    # transfers are dramatically slower (see run_initial_qc below).
    if url.startswith("ftp://"):
        url = url.replace("ftp://", "https://", 1)
    _LOGGER.info(f"Downloading remote file: {url}")
    _LOGGER.info(f"Local path: {os.path.abspath(path)}")
    try:
        urllib.request.urlretrieve(url, path)
        _LOGGER.info("File downloaded successfully!")
    except Exception as e:
        _LOGGER.error("File download failed.")
        if not no_fail:
            raise e
        _LOGGER.error("File download failed. Continuing anyway...")


def get_genome_digest(genome: str) -> str | None:
    """
    Return the canonical seqcol digest for a standardized genome alias.

    Uses the pinned ``CANONICAL_GENOME_DIGESTS`` registry (the same digests used
    for bigBed chrom sizes and refgenie FASTA pulls). Returns ``None`` for
    genomes without a canonical digest.
    """
    return CANONICAL_GENOME_DIGESTS.get(genome)


def example_bedbase_config():
    """Return example configuration for BedBase."""
    return {
        "database": {
            "host": "localhost",
            "port": 5432,
            "user": "postgres",
            "password": "docker",
            "database": "bedbase",
            "dialect": "postgresql",
            "driver": "psycopg",
        },
        "qdrant": {
            "host": "localhost",
            "port": 6333,
            "api_key": None,
            "collection": "test_collection",
        },
        "server": {"host": "0.0.0.0", "port": 8000},
        "path": {
            "region2vec": "databio/r2v-encode-hg38",
            "text2vec": "sentence-transformers/all-MiniLM-L6-v2",
            "sparse_model": "prithivida/Splade_PP_en_v2",
        },
        # Each URL set here gets that model's embeddings from a server instead
        # of loading it in-process; unset means local (needs bbconf[local]).
        "embedding_server": {
            "text_url": None,
            "sparse_url": None,
            "region_url": None,
            "api_key": None,
        },
        "access_methods": {
            "http": {
                "type": "https",
                "description": "HTTP compatible path",
                "prefix": "https://data2.bedbase.org/",
            },
            "s3": {
                "type": "s3",
                "description": "S3 compatible path",
                "prefix": "s3://data2.bedbase.org/",
            },
            "local": {
                "type": "https",
                "description": "How to serve local files.",
                "prefix": "/static/",
            },
        },
        "s3": {
            "endpoint_url": None,
            "aws_access_key_id": None,
            "aws_secret_access_key": None,
            "bucket": "bedbase",
        },
    }


def save_example_bedbase_config(path: str) -> None:
    """
    Save example configuration for BedBase.

    Args:
        path: Path to the file.
    """
    file_path = os.path.abspath(os.path.join(path, "bedbase_config.yaml"))
    FilesManager.save_yaml(example_bedbase_config(), file_path)
    _LOGGER.info(f"Example BedBase configuration saved to: {file_path}")


def standardize_pep(
    pep: peprs.Project, standard_columns: list = None, model: str = "BEDBASE"
) -> peprs.Project:
    """
    Standardize PEP file by using bedMS standardization model.

    Args:
        pep: Peprs project.
        standard_columns: List of columns to standardize.
        model: Model name to use for standardization.

    Returns:
        Peprs project.
    """

    try:
        import peppy
        from bedms import AttrStandardizer
    except ImportError as e:
        raise BedBossException(
            "PEP standardization needs `bedboss[standardize]`"
        ) from e

    if standard_columns is None:
        standard_columns = ["library_source", "assay", "genome", "species_name"]
    standardizer = AttrStandardizer(repo_id=BEDMS_REPO_ID, model_name=model.lower())
    # bedms only accepts peppy projects
    suggestions = standardizer.standardize(peppy.Project.from_pandas(pep.to_pandas()))

    changes = {}
    if suggestions is None:
        return pep
    for original, suggestion_dict in suggestions.items():
        for suggestion, value in suggestion_dict.items():
            if value > 0.9 and suggestion in standard_columns:
                if suggestion not in changes:
                    changes[suggestion] = {original: value}
                else:
                    if list(changes[suggestion].values())[0] < value:
                        changes[suggestion] = {original: value}

    raw_pep = pep.to_dict(raw=True)
    # peprs stores samples as a list of row dicts, so rename the key in each row
    samples = raw_pep[SAMPLE_RAW_DICT_KEY]
    columns = set(samples[0]) if samples else set()
    for suggestion, original_dict in changes.items():
        original_key = list(original_dict.keys())[0]
        if suggestion not in columns and original_key in columns:
            for row in samples:
                row[suggestion] = row.pop(original_key)
            columns.discard(original_key)
            columns.add(suggestion)

    return peprs.Project.from_dict(raw_pep)


def cleanup_pm_temp(pm: PipelineManager) -> None:
    """
    Cleanup temporary files from the PipelineManager.

    Args:
        pm: PipelineManager.
    """
    if len(pm.cleanup_list_conditional) > 0:
        for cleandir in pm.cleanup_list_conditional:
            try:
                items_to_clean = glob.glob(cleandir)
                for clean_item in items_to_clean:
                    if os.path.isfile(clean_item):
                        os.remove(clean_item)
                    elif os.path.isdir(clean_item):
                        os.rmdir(clean_item)
            except Exception as e:
                _LOGGER.error(f"Error cleaning up: {e}")
        pm.cleanup_list_conditional = []


def calculate_time(func):
    @wraps(func)
    def wrapper(*args, **kwargs):

        # print(f"--> Arguments: {args}")
        # print(f"--> Keyword arguments: {kwargs}")

        start_time = time.time()
        result = func(*args, **kwargs)
        end_time = time.time()
        execution_time = end_time - start_time

        hours, remainder = divmod(execution_time, 3600)
        minutes, seconds = divmod(remainder, 60)

        print(
            f"Function '{func.__name__}' executed in {int(hours)} hours, {int(minutes)} minutes, and {seconds:.2f} seconds"
        )

        return result

    return wrapper


def run_initial_qc(url: str, min_region_width: int = MIN_REGION_WIDTH) -> int:
    """
    Run initial QC on the bed file.

    Args:
        url: URL of the file.
        min_region_width: Minimum region width threshold to pass the quality check.

    Returns:
        File size in bytes (0 if unable to determine).

    Raises:
        QualityException: If the file fails quality checks (includes file_size attribute).
    """
    _LOGGER.info(f"Running initial QC on the bed file: {url}")

    file_size = 0

    # Read over https, not ftp: NCBI serves the same paths on both, and an ftp
    # read of the first 10 KB takes ~30 s versus ~1 s over https.
    check_url = url.replace("ftp://", "https://") if url.startswith("ftp://") else url

    # Check file size before downloading content
    try:
        response = requests.head(check_url, allow_redirects=True)
        content_length = response.headers.get("Content-Length")
        if content_length:
            file_size = int(content_length)
        if file_size > MAX_FILE_SIZE_QC:
            file_size_mb = file_size / (1024 * 1024)
            max_size_mb = MAX_FILE_SIZE_QC / (1024 * 1024)
            raise QualityException(
                f"Initial QC failed for '{url}'. File size is '{file_size_mb:.2f} MB', where max file size is set to: '{max_size_mb:.0f} MB'",
                file_size=file_size,
            )
    except requests.RequestException as err:
        _LOGGER.warning(f"Unable to check file size: {err}. Continuing with QC...")

    try:
        with urllib.request.urlopen(check_url) as response:
            with gzip.GzipFile(fileobj=response) as f:
                content = f.read(10240).decode()  # Read first 10KB after decompression

        df = pd.read_csv(StringIO(content), sep="\t", header=None)
        mean_width = (df.iloc[:, 2] - df.iloc[:, 1])[:-1].mean()

    except Exception as err:
        _LOGGER.warning(
            "Unable to read the file, initial QC failed, but continuing anyway..."
            f"Error: {str(err)}"
        )
        return file_size

    if mean_width < min_region_width:
        raise QualityException(
            f"Initial QC failed for '{url}'. Mean region width is '{mean_width}', where min region width is set to: '{min_region_width}'",
            file_size=file_size,
        )

    _LOGGER.info(f"Initial QC passed for {url}")
    return file_size
