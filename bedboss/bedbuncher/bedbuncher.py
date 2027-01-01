import logging

import peprs
from bbconf import BedBaseAgent
from peppy.pephubclient import PEPHubClient
from peppy.pephubclient.helpers import is_registry_path

from bedboss.exceptions import BedBossException

_LOGGER = logging.getLogger("bedboss")


def run_bedbuncher(
    bedbase_config: str | BedBaseAgent,
    record_id: str,
    bed_set: list[str],
    output_folder: str,
    name: str = None,
    description: str = None,
    annotation: dict = None,
    upload_s3: bool = False,
    no_fail: bool = False,
    force_overwrite: bool = False,
    lite: bool = False,
) -> None:
    """
    Add bedset to the database.

    Args:
        bedbase_config: BedBaseConf object or path to config file.
        record_id: Record identifier or name to be used in database.
        bed_set: Bedset object or list of bedfiles ids.
        output_folder: Path to the output folder.
        name: Name of the bedset.
        description: Bedset description.
        annotation: Bedset annotation (author, source, summary, etc.).
        upload_s3: Whether to upload files to s3.
        no_fail: Whether to raise an error if bedset was not added to the database.
        force_overwrite: Whether to overwrite the record in the database.
        lite: Whether to run the pipeline in lite mode.
    """
    _LOGGER.info(f"Adding bedset {record_id} to the database")

    if isinstance(bedbase_config, str):
        bbagent = BedBaseAgent(bedbase_config, init_ml=False)
    else:
        bbagent = bedbase_config

    if not record_id:
        raise BedBossException(
            "bedset_name was not provided correctly. Please provide it in pep name or as argument"
        )

    bbagent.bedset.create(
        identifier=record_id,
        name=name,
        bedid_list=bed_set,
        statistics=True,
        description=description,
        upload_s3=upload_s3,
        plots={},
        local_path=output_folder,
        no_fail=no_fail,
        overwrite=force_overwrite,
        annotation=annotation,
        processed=not lite,
    )


def run_bedbuncher_form_pep(
    bedbase_config: str,
    bedset_pep: str | peprs.Project,
    output_folder: str,
    bedset_name: str = None,
    upload_s3: bool = False,
    no_fail: bool = False,
    force_overwrite: bool = False,
) -> str:
    """
    Create bedset from pep and add it to the database.

    Args:
        bedbase_config: BedBaseConf object or path to the config file.
        bedset_pep: Path to the pep file or pephub registry path.
        output_folder: Path to the output folder.
        bedset_name: Name of the bedset.
        upload_s3: Whether to upload files to s3.
        no_fail: Whether to raise an error if bedset was not added to the database.
        force_overwrite: Whether to overwrite the record in the database.

    Returns:
        Bedset name.
    """
    if isinstance(bedset_pep, peprs.Project):
        pep_of_bed = bedset_pep
    elif isinstance(bedset_pep, str):
        if is_registry_path(bedset_pep):
            pep_of_bed = PEPHubClient().load_project(bedset_pep)
        else:
            pep_of_bed = peprs.Project(bedset_pep)
    else:
        raise ValueError(
            "bedset_pep should be either path to the pep file or pephub registry path"
        )

    bedfiles_list = [
        bedfile_id.get("record_identifier") or bedfile_id.sample_name
        for bedfile_id in pep_of_bed.samples
    ]

    run_bedbuncher(
        bedbase_config=bedbase_config,
        record_id=bedset_name or pep_of_bed.name,
        bed_set=bedfiles_list,
        output_folder=output_folder,
        name=bedset_name or pep_of_bed.name,
        description=pep_of_bed.description,
        upload_s3=upload_s3,
        no_fail=no_fail,
        force_overwrite=force_overwrite,
    )
    return bedset_name


# if __name__ == "__main__":
#     run_bedbuncher(
#         "/home/bnt4me/virginia/repos/bbuploader/config_db_local.yaml",
#         record_id="test_bedset",
#         name="This is a name",
#         bed_set=[
#             "bbad85f21962bb8d972444f7f9a3a932",
#             "0dcdf8986a72a3d85805bbc9493a1302",
#         ],
#         output_folder="/home/bnt4me/virginia/",
#         description="This is a description",
#         upload_s3=True,
#         no_fail=True,
#     )

# run_bedbuncher_form_pep(
#     "/home/bnt4me/virginia/repos/bbuploader/config_db_local.yaml",
#     bedset_name="pephub_test",
#     bedset_pep="khoroshevskyi/bedbunch:default",
# )
