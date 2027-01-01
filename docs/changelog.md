# Changelog

This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html) and [Keep a Changelog](https://keepachangelog.com/en/1.0.0/) format.


# [Unreleased]
## Changed:
- **Breaking:** `pip install bedboss` no longer installs torch and the embedding models. Uploads and reprocessing without `--lite`, `delete-bed` and reindexing need `pip install "bedboss[local]"`, or embedding servers in the bedbase config.
- Commands that do not use the models no longer load them: everything with `--lite`, `update-genomes`, `delete-bedset`, `download-umap`, and the commands for BEDsets, tokens and universes.
- Requires peppy 0.51, which includes the PEPhub client, instead of `pephubclient` and `eido`.
- `download-umap` and `update-umap-metadata` leave out ENCODE's files of predicted binding sites (TRACE footprints and PWM matches), which were 80% of the hg38 UMAP. Footprints measured in an experiment stay. The files are found with the newest public export and ENCODE's list of footprint experiments, so both commands need internet access to those.
- bigBed files are now built for any reference genome refgenie knows, not only human and mouse. The genome the reference-genome validator predicts is stored in the classification by its seqcol digest and that digest drives the bigBed; when refgenie has no curated UCSC name for it, its refgenie alias is used. Before, a file on any other genome was left unnamed and got no bigBed.
- Reference-genome chromosome sizes now come only from refgenie. The bundled `bedboss/assembly_sizes.json` was removed, so the chromosome-fit cross-check in genome naming is gone: a file is named from its submitted name and species, and fit-based identification is left to the validator. Assemblies refgenie does not have yet are no longer identified (they come back `undefined`); the list to add to refgenie is a TODO in `bedboss/refgenome_validator/const.py` (see `issue_refgenie.md`).
- Full uploads get the statistics reference files (GC content, TSS distance, genomic partitions) from the local refgenie store automatically, instead of a folder passed with `--references`. If refgenie has the genome's FASTA locally, GC content is computed; a GTF asset adds TSS distance and partitions; whatever refgenie does not have locally is skipped (the file still gets the numbers that need no reference). The `--references` / `BEDBOSS_REFERENCES` option was removed from the run and upload commands; `bedboss fill-stats` keeps its own `prep` and `--references` for batch backfill. Built references are cached under the bedboss cache so each genome is prepared once.

# [0.16.0] - 2026-12-24
## Changed:
- The genome name of a BED file is found by ruling assemblies out: a file cannot be on an assembly if it uses a chromosome that the assembly does not have, or has a region past the end of one. If one assembly of the species is left, the file gets its name. If several are left, the submitted name picks one of them. Before, bedboss took the best-scoring human or mouse reference, which often named an mm10 file mm39, and gave no name when several versions of one assembly scored the same.
- This works for 19 species instead of human and mouse only. The chromosome lengths come with the package (`bedboss/assembly_sizes.json`).
- `standardize_genome_name` no longer takes a `reference_validator`.
- Requires `bbconf>=0.20.0`.
- Every command gives each database statement 60 seconds. To allow more, set `PGOPTIONS='-c statement_timeout=10min'`. `fill-stats` used to discard `PGOPTIONS`; now it adds to it.
- `bedboss fill-stats save` saves at most 100,000 files in one run, prints how many are left, and continues with `--after <id>`. See [How to save statistics](how-to/how-to-save-statistics.md). It no longer prints "Missing before" and "Missing after", which read three whole tables twice.
- `fill-stats` (`save`, `nightly`, `blank` and `restore`), `reindex`, `reindex-text`, the `qdrant` uploads and `snapshot new` ask bedbase.org for one file page before each batch. While that takes more than 3 seconds they wait, and after ten slow minutes they stop. `fill-stats` also pauses after each batch for as long as the batch took.
- `reindex --purge` and `reindex-text --purge` work in small batches. They used to change all files in one statement.
- `scripts/bigbed_backfill`: `save` has the same brake, and no longer has `--batch-size`.
- `bedboss snapshot new` reads `bed` and `bed_metadata` from start to end, not row by row in random order, and logs the plan that really runs. The rows of the metadata file are no longer sorted by id. Each statement may take 30 minutes; there was no limit.
- A plot number entry or BED set summary of more than 1,000,000 characters is refused, also by uploads. A `geo upload-all` run marks that file as failed and goes on.

## Added:
- `bedboss fill-stats save --after`: continue a save that stopped.
- GEO uploads also read the genome from the file name. For files of a whole series, which come without a genome, they read it from the GEO records of the series' samples.
- `bedboss snapshot new` writes the metadata file a second time as gzipped TSV (`metadata_tsv`), for Excel, R, awk and pandas. Lists are joined with commas, and tabs, line breaks and double quotes are replaced.
- The metadata files have a new last column, `bed_url`: the address to download each BED file from.
- `bedboss snapshot new --publish` also uploads every file to `snapshot/latest/`, under names without a date that never change, such as `snapshot/latest/bedbase_metadata.tsv.gz`.

## Fixed:
- `scripts/bigbed_backfill`: `save` prints how many bigBed rows it inserted. Before, it printed a wrong number, such as -3. The rows themselves were saved correctly.

# [0.15.0] - 2026-12-23
## Added:
- `bedboss snapshot new` writes three more Parquet files: `stats`, `genomes` and `embeddings`.
  - `stats` has every scalar column of `bed_stats`, plus `tier1_genomes`, `tier2_genomes` and `tier3_genomes`: the reference genomes each file fits, best first.
  - `genomes` gives the name and digest of each genome that files were compared with.
  - `embeddings` has the region2vec vectors of the files marked `file_indexed`. The file records its `model` and `dimension`, and the manifest also counts the files that have no embedding.
- `bedboss snapshot new` logs each table's size, query plan, and count and scan times.
- `bedboss fill-stats` fills in missing statistics (GC content, TSS distance, genomic partitions) with gtars, without R. `prep` builds the reference files, `list` finds the files, `run` calculates, `save` writes to the database, and `nightly` does all of it for the newest files.
  - Chromosome names are matched by sequence, so a file that says `1` or `NC_000001.11` works the same as one that says `chr1`.
  - Promoter sizes are those of the old R statistics: 100 bp (core) and 2,000 bp (proximal).
  - `save` also writes the region count and mean width, because uploads could store a wrong width, or neither.
  - `save` also writes the numbers behind the plots of a file (a few KB) to `distributions` in `bed_stats`, so the website can draw them without the BED file: region widths, distances between neighbors, positions on the chromosomes, and for human and mouse files the distance to the nearest gene start, observed and expected genomic partitions, and GC content. The format is that of the compressed distributions in #153.
  - Files without a reference genome in BEDbase get the plot numbers that do not need one.
  - `save` leaves out files whose plot numbers are larger than 100,000 characters (normal is under 30,000), because one huge row can stop the database from answering the website.
  - Files whose listed species does not fit their genome name are left out: BEDbase has human and mouse references only, so statistics against the stored name would be meaningless. `blank` clears such statistics that were already saved, and `restore` puts them back.

## Changed:
- R is no longer needed. Full (non-lite) uploads calculate their statistics with gtars, the same way as `bedboss fill-stats`, and save the numbers behind the plots. GC content, TSS distance and genomic partitions need the reference files made by `bedboss fill-stats prep`: give the folder with `--references` or in `BEDBOSS_REFERENCES`. Without it they are left out, and `bedboss fill-stats` can add them later.
- A full upload compares a file with the genome that bedboss chooses for it, not with the one that was submitted.
- The quality control of uploads refuses a BED file that has a region whose start is after its end, or a region wider than 1 billion bp, and `bedboss fill-stats` reports it as failed. One such region makes the statistics and plots of the whole file wrong.
- `bedboss run-stats` writes `<bed file>.stats.json` and no longer starts a pipeline.
- `bedboss snapshot new` now needs a reachable Qdrant server (`qdrant:` in the bedbase config). If Qdrant fails, or more than `--fail-threshold` of the indexed files have no vector, nothing is published.
- `bedboss download-umap` needs the new `umap` extra (`pip install 'bedboss[umap]'`). `umap-learn` used to come with bbconf, which makes it optional in 0.19.0. The extra installs `bbconf[umap]`, so the saved UMAP model uses the same `pynndescent` that bbconf loads it with.
- Bi-vector search is off by default from bbconf 0.19.0, so the bi-vector option of `scripts/eval/evaluation.py` and `scripts/qdrant/upload_bivec/` need `qdrant.text_collection` in the bedbase config.

## Fixed:
- `scripts/eval/evaluation.py`: the semantic option calls `hybrid_search`; it called `semantic_search`, which bbconf renamed.
- `scripts/qdrant/upload_bivec/text_bivec.py` uploads through `qdrant_client`; the attribute it used no longer exists.

## Removed:
- The R scripts, the R service, `bedboss install-requirements`, the plot pictures of BED files, and the options that only R used: `--ensdb`, `--open-signal-matrix`, `--just-db-commit`, and `--heavy` and `--bedset-heavy` for BED sets. The open chromatin plot has no replacement. `refgenie` is no longer a dependency.
- The `Dockerfile` and the "Run BEDboss in Docker" guide. They served the weekly AWS Fargate job, which was turned off.

# [0.14.0] - 2026-11-12
## Changed:
- Reference genomes are now sourced from a single canonical registry (`hg38`, `hg19`, `mm10`, one seqcol digest each). bigBed generation reuses the chrom sizes already loaded by the reference-genome validator (passed directly to `RegionSet.to_bigbed` as a dict — no temporary chrom.sizes file) instead of looking them up through `refgenconf`.
- Migrated genome-FASTA retrieval (used for bedstat GC content) to the new `refgenie` 1.0 package. The FASTA is pulled on demand for the canonical statistics genomes only; other genomes skip GC content. The `refgenie` client configures itself from the environment (`REFGENIE_HOME_PATH`) and initializes on first use — no manual `refgenie init` required.

## Removed:
- Dropped the `refgenconf` dependency (replaced by `refgenie>=1.0.0a3`).
- Removed the `--rfg-config` CLI option and the `rfg_config` parameter throughout the pipeline. Reference genome configuration is now handled by refgenie's own environment configuration.
# [0.13.0] - 2026-11-21
## Changed:
- `bedms` is now an optional extra: `pip install "bedboss[standardize]"`. It is imported only when a PEP is standardized, so a base install has no torch from bedMS.
- `matplotlib` and `seaborn` (used by bedstat) are now listed as dependencies; they used to arrive through `bbconf` -> `geniml[ml]`.
- Requires `bbconf>=0.17.0`. Embeddings can come from servers set in the config's new `embedding_server:` block; models are still named in `path:`. `save_example_bedbase_config` writes both blocks. In-process models need `bbconf[local]`.
- The genome name of a file comes from one function, `bedboss.genome_names.choose_genome`, which uses the submitted name, the species and the reference fit.
  - Common assemblies of other species keep their name (`tair10`, `rn6`, `susscr11`). They used to become `undefined`.
  - If a submission names several genomes, the species of the sample picks one. The first human or mouse name used to win.
  - A file of another species no longer gets a human or mouse name because its chromosomes happen to fit.
- Removed `scripts/update_genome_alias.sql`. It gave every file its closest human or mouse genome, however poor the fit, and overwrote the submitted names.
- Short genome names that bedboss does not recognize are now stored as `undefined`. Names longer than 10 characters, such as genome digests, are kept as given.

## Fixed:
- The initial QC of GEO files reads them over https instead of ftp. Each check took about a minute over ftp and now takes under a second, which made the daily GEO upload many times slower than it needed to be.

# [0.12.2] - 2026-10-20
## Fixed:
- `bedboss geo upload-all` and `upload-gse` now stop with an error on a database or S3 error instead of logging it and moving on. Before, a broken database schema made every insert fail while the job still exited 0.

# [0.12.1] - 2026-10-16
## Fixed:
- `bedboss snapshot new` crashed on the bedsets export under SQLAlchemy 2.1, which reports JSON columns as `object` instead of `dict`. JSON columns are now detected by type.
- `bedboss snapshot new` turns off `statement_timeout` on its export connection, so long table scans are not cancelled by the app role's limit.

# [0.12.0] - 2026-08-18
## Changes:
- All references to `upload_pephub` have been removed from function signatures, docstrings, and internal logic across the codebase, including in `bedboss.py`, `bedbuncher.py`, `bbuploader/main.py`, `bedboss_hpc.py`, and the CLI (`cli.py`). This means users can no longer upload to PEPHub using any part of the pipeline. 
- Removed unused logging setup from `bedboss/bbuploader/__init__.py` and added `logmuse` import to `cli.py` for consistent logging across the CLI. 
- Fixed a bug in `_read_bed_file` in `bedclassifier.py` to only drop columns that are entirely NA, instead of any column with any NA.
- Added import for `snapshot_app` in `cli.py` from `bedboss.scripts.snapshot`.
- Added Analysis files functionality.

# [0.11.1] - 2026-04-22
## Changed:
- Migrated to new yacman version 1.0.0


# [0.11.0] - 2026-04-17
## Added:
- HPC module for running bedboss on HPC
- CLI tool for bulk uploading files to Qdrant

## Fixed:
- Bed classifier
- DB connection


# [0.10.0] - 2026-04-05
## Added:
- Creation of parquet file for umap with more metadata inside

## Changed:
- Testing version of new peppy
- New project style
- Modernized docstrings and typing


# [0.9.6] - 2026-02-18
## Added:
- Added scripts for downloading and analyzing ENCODE metadata

## Changed:
- Updated pep processing in GEO uploader and bedboss
- Updated UMAP creation


# [0.9.5] - 2026-02-16
## Changed:
- Improved metadata extractor with expanded cell line and assay extraction
- Updated UMAP creation scripts
- Updated requirements


# [0.9.4] - 2026-02-06
## Fixed:
- Fixed large downloads of embeddings from qdrant


# [0.9.3] - 2026-02-04
## Changed:
- Improved genome predictor
- Updated bbconf version requirement

## Fixed:
- Added file check for GEO files that don't have size in their soft data


# [0.9.2] - 2026-01-31
## Added:
- Added file size check for project-level files in GEO uploader


# [0.9.1] - 2026-01-31
## Changed:
- Removed unpredictable cell lines from metadata extractor


# [0.9.0] - 2026-01-31
## Added:
- Processing of gse series bed files #143
- Added metadata extraction from description if cell line or assay is not avaliable

## Changed:
- Improved reference genome predictor

## Fixed:
- Fix reference genome update and upload in bedbase db #144

# [0.8.2] - 2025-09-22
## Fixed:
- Downloading Refgenie chrom sizes (due to endpoint change)


# [0.8.1] - 2025-09-12
## Fixed:
- Creation of UMAP 

# [0.8.0] - 2025-09-11
## Added:

- Added CLI for automatic UMAP generation from qdrant
- Added "generate UMAP" cli command

## Changed:
- Changed data source of chrom sizes in bed reference validator to new refgenie.

## Fixed:
- Fixed bedboss logger
- Improved vector db reindexing
- Improved efficiency of bdd Reference validator function


# [0.7.3] - 2025-06-28
## Added:
- Added filter for rerunning unprocessed bed files based on genome


# [0.7.2] - 2025-06-21
## Changed:
- Updated path to the bigbed output folder
- Added update of metadata of the bed file
- Updated docker file 
- Remove bedqc module


# [0.7.1] - 2025-04-22
## Fixed
- Minor bug fixes

# [0.7.0] - 2025-04-21

## Added
- Added dockerfile
- Added R processing as separate service
- Added initial qc for GEO data (QC, without loading full data)
- Refactored R code
- Added summary for bedsets #112 
- Added original submission date of geo to the table #95 

## Changed:
- Improved logging
- Fixed python3.12 warnings
- Improved bedmaker. (identifier, bigbed, qc)
- Removed bedqc module - moved it to handle everything by RegionSet object
- Improved bedclasifier #101
- Fixed #97 
- Fixed #110
- Fixed multiple bugs in geo uploader
- Switched RegionSet from geniml to RegionSet from Gtars

# [0.6.0] - 2025-01-17

## Added:
- Added open_chromatin plot back into processing.
- Added gtrs dependency, that calculates gc content.
- Added skipper that automatically skips samples in pep that were already processed.
- Added lite functionality to main functions that allows to run uploading without using any heavy processing.
- Added function that will reprocess files, if they were unprocessed in the bedbase.
- Added function that predicts genome if genome wasn't provided

## Changed:
- Important speed improvements.



# [0.5.0] - 2025-01-16

## Added

- Added open_chromatin plot back into processing.
- Added gtrs dependency, that calculates gc content.
- Added skipper that automatically skips samples in pep that were already processed.
- Added lite functionality to main functions that allows to run uploading without using any heavy processing.
- Added function that will reprocess files, if they were unprocessed in the bedbase.
- Added function that predicts genome if genome wasn't provided.

## Fixes
- Important speed improvements.
- Improved requirements checker.
- Minor bug fixes.

# [0.4.1] - 2024-09-20
## Added
- Standardization of peps using bedbase bedms schema
- Reference validator module

## Fixed
- Pipeline failures (due to pipeline manager)
- Failure in cleaning temp files


# [0.4.0] - 2024-08-26
## Added
- Added bbuploader (GEO uploader)

# [0.3.0] - 2024-08-21
## Added
- Added classifier
- Added create universe uploader
- Added tokenization and token uploader

## Changes
- Updated efficiency of CLI help


# [0.2.1] - 2024-04-09
## Changed
- small naming tweaks

## Added
- added requirement check to cli


# [0.2.0] - 2024-04-08
## Changed
- moved all uploading functionality to the `bbconf` package

## Added
- added commands for indexing bedfiles
- added commands for deleting bedfiles and bedsets


## [0.1.0] - 2024-01-26
### Added
- Initial alpha release
