# Command line interface reference

BEDboss is command-line tool-manager and a set of tools for working with BED files and BEDbase. Main components of BEDboss are: </br>
1) Pipeline for processing BED files: bedmaker, bedqc, and bedstats.</br>
2) Indexing of the Bed files in bedbase</br>
3) Managing bed and bedsets in the database</br>

Here you can see the command-line usage instructions for the main bedboss command and for each subcommand:

## `bedboss --help`
```console
                                                                                
 Usage: bedboss [OPTIONS] COMMAND [ARGS]...                                     
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ --version             -v             App version                             │
│ --verbosity                   <int>  Set logging level: 1 (CRITICAL) to 5    │
│                                      (DEBUG)                                 │
│ --logdev                             Use developer logging format            │
│ --silent                             Silence logging                         │
│ --install-completion                 Install completion for the current      │
│                                      shell.                                  │
│ --show-completion                    Show completion for the current shell,  │
│                                      to copy it or customize the             │
│                                      installation.                           │
│ --help                               Show this message and exit.             │
╰──────────────────────────────────────────────────────────────────────────────╯
╭─ Commands ───────────────────────────────────────────────────────────────────╮
│ run-all               Run all the bedboss pipeline for a single bed file     │
│ run-pep               Run the all bedboss pipeline for a bed files in a PEP  │
│ run-pep-hpc           Split a large PEP into N chunks and submit each as a   │
│                       SLURM job. Idempotent: re-run to resume failed/pending │
│                       chunks.                                                │
│ run-pep-hpc-status    Show status of a run-pep-hpc workdir.                  │
│ reprocess-all         Run unprocessed files or reprocess them. Currently,    │
│                       only hg38, hg19, and mm10 genomes are supported.       │
│ reprocess-one         Run unprocessed file, or reprocess it [Only 1 file]    │
│ reprocess-bedset      Reprocess a bedset                                     │
│ make-bed              Create a bed files from a  file                        │
│ make-bigbed           Create a bigbed files form a bed file                  │
│ run-stats             Create the statistics for a single bed file.           │
│ reindex               Reindex the bedbase database and insert all files to   │
│                       the qdrant database.                                   │
│ reindex-text          Reindex semantic (text) search.                        │
│ make-bedset           Create a bedset from a pep file, and insert it to the  │
│                       bedbase database.                                      │
│ init-config           Initialize the new, sample configuration file          │
│ delete-bed            Delete bed from the bedbase database                   │
│ delete-bedset         Delete BedSet from the bedbase database                │
│ tokenize-bed          Tokenize a bedfile                                     │
│ delete-tokenized      Delete tokenized bed file                              │
│ convert-universe      Convert bed file to universe                           │
│ update-genomes        Update reference genomes in the database               │
│ download-umap         Download UMAP                                          │
│ update-umap-metadata  Update UMAP parquet metadata without regenerating      │
│                       geometry                                               │
│ check-requirements    Check installed R packages                             │
│ verify-config         Verify configuration file                              │
│ geo                   Automatic BEDbase uploader for GEO data                │
│ qdrant                Qdrant reindexing commands for HPC.                    │
│ snapshot              Create and manage bulk metadata snapshots of the       │
│                       bedbase database.                                      │
│ files                 Upload and manage standalone analysis files            │
│                       (openSignalMatrix, models, other analysis inputs).     │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss geo --help`
```console

 Usage: bedboss geo [OPTIONS] COMMAND [ARGS]...                                 
                                                                                
 Automatic BEDbase uploader for GEO data                                        
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ --version  -v      <bool>  App version                                       │
│ --help             <bool>  Show this message and exit.                       │
╰──────────────────────────────────────────────────────────────────────────────╯
╭─ Commands ───────────────────────────────────────────────────────────────────╮
│ upload-all  Run bedboss uploading pipeline for specified genome in specified │
│             period of time.                                                  │
│ upload-gse  Run bedboss uploading pipeline for GSE.                          │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss geo upload-all --help`
```console

 Usage: bedboss geo upload-all [OPTIONS]                                        
                                                                                
 Run bedboss uploading pipeline for specified genome in specified period of     
 time.                                                                          
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                              <str>   Path to bedbase     │
│                                                          config file         │
│                                                          [required]          │
│ *  --outfolder                                   <str>   Path to output      │
│                                                          folder              │
│                                                          [required]          │
│    --geo-tag                                     <str>   GEO tag to use:     │
│                                                          'samples' or        │
│                                                          'series' [Default:  │
│                                                          samples]            │
│                                                          [default: samples]  │
│    --start-date                                  <str>   The earliest date   │
│                                                          when opep was       │
│                                                          updated [Default:   │
│                                                          2000/01/01]         │
│    --end-date                                    <str>   The latest date     │
│                                                          when opep was       │
│                                                          updated [Default:   │
│                                                          today's date]       │
│    --search-limit                                <int>   Limit of projects   │
│                                                          to be searched.     │
│                                                          [Default: 50]       │
│                                                          [default: 50]       │
│    --search-offset                               <int>   Limit of projects   │
│                                                          to be searched.     │
│                                                          [Default: 0]        │
│                                                          [default: 0]        │
│    --download-limit                              <int>   Limit of projects   │
│                                                          to be downloaded    │
│                                                          [Default: 100]      │
│                                                          [default: 100]      │
│    --genome                                      <str>   Reference genome    │
│                                                          [Default: None]     │
│                                                          (e.g. hg38) - if    │
│                                                          None, all genomes   │
│                                                          will be processed   │
│    --preload              --no-preload           <bool>  Download bedfile    │
│                                                          before caching it.  │
│                                                          [Default: True]     │
│                                                          [default: preload]  │
│    --create-bedset        --no-create-bedset     <bool>  Create bedset from  │
│                                                          bed files.          │
│                                                          [Default: True]     │
│                                                          [default:           │
│                                                          create-bedset]      │
│    --overwrite            --no-overwrite         <bool>  Overwrite existing  │
│                                                          bedfiles. [Default: │
│                                                          False]              │
│                                                          [default:           │
│                                                          no-overwrite]       │
│    --overwrite-bedset     --no-overwrite-bed…    <bool>  Overwrite existing  │
│                                                          bedset. [Default:   │
│                                                          False]              │
│                                                          [default:           │
│                                                          overwrite-bedset]   │
│    --overwrite-downlo…    --no-overwrite-dow…    <bool>  Re-download         │
│                                                          preloaded files     │
│                                                          even if they exist  │
│                                                          locally. [Default:  │
│                                                          False]              │
│                                                          [default:           │
│                                                          no-overwrite-downl… │
│    --rerun                --no-rerun             <bool>  Re-run all the      │
│                                                          samples. [Default:  │
│                                                          False]              │
│                                                          [default: no-rerun] │
│    --run-skipped          --no-run-skipped       <bool>  Run skipped         │
│                                                          projects. [Default: │
│                                                          False]              │
│                                                          [default:           │
│                                                          run-skipped]        │
│    --run-failed           --no-run-failed        <bool>  Run failed          │
│                                                          projects. [Default: │
│                                                          False]              │
│                                                          [default:           │
│                                                          run-failed]         │
│    --standardize-pep      --no-standardize-p…    <bool>  Standardize pep     │
│                                                          with BEDMESS.       │
│                                                          [Default: False]    │
│                                                          [default:           │
│                                                          no-standardize-pep] │
│    --use-skipper          --no-use-skipper       <bool>  Use skipper to skip │
│                                                          projects if they    │
│                                                          were processed      │
│                                                          locally [Default:   │
│                                                          False]              │
│                                                          [default:           │
│                                                          no-use-skipper]     │
│    --reinit-skipper       --no-reinit-skipper    <bool>  Reinitialize        │
│                                                          skipper. [Default:  │
│                                                          False]              │
│                                                          [default:           │
│                                                          no-reinit-skipper]  │
│    --lite                 --no-lite              <bool>  Run the pipeline in │
│                                                          lite mode.          │
│                                                          [Default: False]    │
│                                                          [default: no-lite]  │
│    --references                                  <str>   Folder made by      │
│                                                          `bedboss fill-stats │
│                                                          prep`. Without it,  │
│                                                          or in lite mode, GC │
│                                                          content, TSS        │
│                                                          distance and        │
│                                                          genomic partitions  │
│                                                          are left out.       │
│                                                          [env var:           │
│                                                          BEDBOSS_REFERENCES] │
│    --help                                        <bool>  Show this message   │
│                                                          and exit.           │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss geo upload-gse --help`
```console

 Usage: bedboss geo upload-gse [OPTIONS]                                        
                                                                                
 Run bedboss uploading pipeline for GSE.                                        
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                              <str>   Path to bedbase     │
│                                                          config file         │
│                                                          [required]          │
│ *  --outfolder                                   <str>   Path to output      │
│                                                          folder              │
│                                                          [required]          │
│ *  --gse                                         <str>   GSE number that can │
│                                                          be found in pephub. │
│                                                          eg. GSE123456       │
│                                                          [required]          │
│    --geo-tag                                     <str>   GEO tag to use:     │
│                                                          'samples' or        │
│                                                          'series' [Default:  │
│                                                          samples]            │
│                                                          [default: samples]  │
│    --create-bedset        --no-create-bedset     <bool>  Create bedset from  │
│                                                          bed files.          │
│                                                          [Default: True]     │
│                                                          [default:           │
│                                                          create-bedset]      │
│    --genome                                      <str>   reference genome to │
│                                                          upload to database. │
│                                                          If None, all        │
│                                                          genomes will be     │
│                                                          processed           │
│    --preload              --no-preload           <bool>  Download bedfile    │
│                                                          before caching it.  │
│                                                          [Default: True]     │
│                                                          [default: preload]  │
│    --rerun                --no-rerun             <bool>  Re-run all the      │
│                                                          samples. [Default:  │
│                                                          False]              │
│                                                          [default: rerun]    │
│    --run-skipped          --no-run-skipped       <bool>  Run skipped         │
│                                                          projects. [Default: │
│                                                          False]              │
│                                                          [default:           │
│                                                          run-skipped]        │
│    --run-failed           --no-run-failed        <bool>  Run failed          │
│                                                          projects. [Default: │
│                                                          False]              │
│                                                          [default:           │
│                                                          run-failed]         │
│    --overwrite            --no-overwrite         <bool>  Overwrite existing  │
│                                                          bedfiles. [Default: │
│                                                          False]              │
│                                                          [default:           │
│                                                          no-overwrite]       │
│    --overwrite-bedset     --no-overwrite-bed…    <bool>  Overwrite existing  │
│                                                          bedset. [Default:   │
│                                                          False]              │
│                                                          [default:           │
│                                                          overwrite-bedset]   │
│    --overwrite-downlo…    --no-overwrite-dow…    <bool>  Re-download         │
│                                                          preloaded files     │
│                                                          even if they exist  │
│                                                          locally. [Default:  │
│                                                          False]              │
│                                                          [default:           │
│                                                          no-overwrite-downl… │
│    --standardize-pep      --no-standardize-p…    <bool>  Standardize pep     │
│                                                          with BEDMESS.       │
│                                                          [Default: False]    │
│                                                          [default:           │
│                                                          no-standardize-pep] │
│    --use-skipper          --no-use-skipper       <bool>  Use local skipper   │
│                                                          to skip projects if │
│                                                          they were processed │
│                                                          locally [Default:   │
│                                                          False]              │
│                                                          [default:           │
│                                                          no-use-skipper]     │
│    --reinit-skipper       --no-reinit-skipper    <bool>  Reinitialize        │
│                                                          skipper. [Default:  │
│                                                          False]              │
│                                                          [default:           │
│                                                          no-reinit-skipper]  │
│    --lite                 --no-lite              <bool>  Run the pipeline in │
│                                                          lite mode.          │
│                                                          [Default: False]    │
│                                                          [default: no-lite]  │
│    --references                                  <str>   Folder made by      │
│                                                          `bedboss fill-stats │
│                                                          prep`. Without it,  │
│                                                          or in lite mode, GC │
│                                                          content, TSS        │
│                                                          distance and        │
│                                                          genomic partitions  │
│                                                          are left out.       │
│                                                          [env var:           │
│                                                          BEDBOSS_REFERENCES] │
│    --help                                        <bool>  Show this message   │
│                                                          and exit.           │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss run-all --help`
```console

 Usage: bedboss run-all [OPTIONS]                                               
                                                                                
 Run all the bedboss pipeline for a single bed file                             
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --input-file                                 <str>   Path to the input    │
│                                                         file                 │
│                                                         [required]           │
│ *  --input-type                                 <str>   Type of the input    │
│                                                         file. Options are:   │
│                                                         bigwig, bedgraph,    │
│                                                         bed, bigbed, wig     │
│                                                         [required]           │
│ *  --outfolder                                  <str>   Path to the output   │
│                                                         folder               │
│                                                         [required]           │
│ *  --genome                                     <str>   Genome name.         │
│                                                         Example: 'hg38'      │
│                                                         [required]           │
│ *  --bedbase-config                             <str>   Path to the bedbase  │
│                                                         config file          │
│                                                         [required]           │
│    --license-id                                 <str>   License ID. If not   │
│                                                         provided for in      │
│                                                         PEPfor each bed      │
│                                                         file, this license   │
│                                                         will be used         │
│                                                         [default:            │
│                                                         DUO:0000042]         │
│    --narrowpeak         --no-narrowpeak         <bool>  Is the input file a  │
│                                                         narrowpeak file?     │
│                                                         [default:            │
│                                                         no-narrowpeak]       │
│    --check-qc           --no-check-qc           <bool>  Check the quality of │
│                                                         the input file?      │
│                                                         [default: check-qc]  │
│    --chrom-sizes                                <str>   Path to the chrom    │
│                                                         sizes file           │
│    --references                                 <str>   Folder made by       │
│                                                         `bedboss fill-stats  │
│                                                         prep`. Without it,   │
│                                                         or in lite mode, GC  │
│                                                         content, TSS         │
│                                                         distance and genomic │
│                                                         partitions are left  │
│                                                         out.                 │
│                                                         [env var:            │
│                                                         BEDBOSS_REFERENCES]  │
│    --force-overwrite    --no-force-overwrite    <bool>  Force overwrite the  │
│                                                         output files         │
│                                                         [default:            │
│                                                         no-force-overwrite]  │
│    --update             --no-update             <bool>  Update the bedbase   │
│                                                         database with the    │
│                                                         new record if it     │
│                                                         exists. This         │
│                                                         overwrites           │
│                                                         'force_overwrite'    │
│                                                         option               │
│                                                         [default: no-update] │
│    --lite               --no-lite               <bool>  Run the pipeline in  │
│                                                         lite mode. [Default: │
│                                                         False]               │
│                                                         [default: no-lite]   │
│    --upload-qdrant      --no-upload-qdrant      <bool>  Upload to Qdrant     │
│                                                         [default:            │
│                                                         no-upload-qdrant]    │
│    --upload-s3          --no-upload-s3          <bool>  Upload to S3         │
│                                                         [default:            │
│                                                         no-upload-s3]        │
│    --universe           --no-universe           <bool>  Create a universe    │
│                                                         [default:            │
│                                                         no-universe]         │
│    --universe-method                            <str>   Method used to       │
│                                                         create the universe  │
│    --universe-bedset                            <str>   Bedset used used to  │
│                                                         create the universe  │
│    --multi              --no-multi              <bool>  Run multiple samples │
│                                                         [default: no-multi]  │
│    --recover            --no-recover            <bool>  Recover from         │
│                                                         previous run         │
│                                                         [default: recover]   │
│    --dirty              --no-dirty              <bool>  Run without removing │
│                                                         existing files       │
│                                                         [default: no-dirty]  │
│    --help                                       <bool>  Show this message    │
│                                                         and exit.            │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss run-pep --help`
```console

 Usage: bedboss run-pep [OPTIONS]                                               
                                                                                
 Run the all bedboss pipeline for a bed files in a PEP                          
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --pep                                        <str>   PEP file. Local or   │
│                                                         remote path          │
│                                                         [required]           │
│ *  --outfolder                                  <str>   Path to the output   │
│                                                         folder               │
│                                                         [required]           │
│ *  --bedbase-config                             <str>   Path to the bedbase  │
│                                                         config file          │
│                                                         [required]           │
│    --create-bedset      --no-create-bedset      <bool>  Create a new bedset  │
│                                                         [default:            │
│                                                         create-bedset]       │
│    --bedset-id                                  <str>   Bedset ID            │
│    --check-qc           --no-check-qc           <bool>  Check the quality of │
│                                                         the input file?      │
│                                                         [default: check-qc]  │
│    --references                                 <str>   Folder made by       │
│                                                         `bedboss fill-stats  │
│                                                         prep`. Without it,   │
│                                                         or in lite mode, GC  │
│                                                         content, TSS         │
│                                                         distance and genomic │
│                                                         partitions are left  │
│                                                         out.                 │
│                                                         [env var:            │
│                                                         BEDBOSS_REFERENCES]  │
│    --force-overwrite    --no-force-overwrite    <bool>  Force overwrite the  │
│                                                         output files         │
│                                                         [default:            │
│                                                         no-force-overwrite]  │
│    --update             --no-update             <bool>  Update the bedbase   │
│                                                         database with the    │
│                                                         new record if it     │
│                                                         exists. This         │
│                                                         overwrites           │
│                                                         'force_overwrite'    │
│                                                         option               │
│                                                         [default: no-update] │
│    --upload-qdrant      --no-upload-qdrant      <bool>  Upload to Qdrant     │
│                                                         [default:            │
│                                                         upload-qdrant]       │
│    --upload-s3          --no-upload-s3          <bool>  Upload to S3         │
│                                                         [default: upload-s3] │
│    --no-fail            --no-no-fail            <bool>  Do not fail on error │
│                                                         [default:            │
│                                                         no-no-fail]          │
│    --license-id                                 <str>   License ID           │
│                                                         [default:            │
│                                                         DUO:0000042]         │
│    --standardize-pep    --no-standardize-pep    <bool>  Standardize the PEP  │
│                                                         using bedMS          │
│                                                         [default:            │
│                                                         no-standardize-pep]  │
│    --lite               --no-lite               <bool>  Run the pipeline in  │
│                                                         lite mode. [Default: │
│                                                         False]               │
│                                                         [default: no-lite]   │
│    --rerun              --no-rerun              <bool>  Rerun already        │
│                                                         processed samples    │
│                                                         [default: no-rerun]  │
│    --multi              --no-multi              <bool>  Run multiple samples │
│                                                         [default: no-multi]  │
│    --recover            --no-recover            <bool>  Recover from         │
│                                                         previous run         │
│                                                         [default: recover]   │
│    --dirty              --no-dirty              <bool>  Run without removing │
│                                                         existing files       │
│                                                         [default: no-dirty]  │
│    --help                                       <bool>  Show this message    │
│                                                         and exit.            │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss run-pep-hpc --help`
```console

 Usage: bedboss run-pep-hpc [OPTIONS]                                           
                                                                                
 Split a large PEP into N chunks and submit each as a SLURM job. Idempotent:    
 re-run to resume failed/pending chunks.                                        
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --pep                                        <str>   PEP file. Local path │
│                                                         or PEPhub registry   │
│                                                         path.                │
│                                                         [required]           │
│ *  --workdir                                    <str>   Working directory    │
│                                                         for chunks, sbatch   │
│                                                         files, manifest, and │
│                                                         state.               │
│                                                         [required]           │
│ *  --n-chunks                                   <int>   Number of chunks to  │
│                                                         split the PEP into.  │
│                                                         [required]           │
│ *  --outfolder                                  <str>   Path to the output   │
│                                                         folder (shared       │
│                                                         across chunks).      │
│                                                         [required]           │
│ *  --bedbase-config                             <str>   Path to the bedbase  │
│                                                         config file          │
│                                                         [required]           │
│    --create-bedset      --no-create-bedset      <bool>  Create a new bedset  │
│                                                         [default:            │
│                                                         create-bedset]       │
│    --check-qc           --no-check-qc           <bool>  Check the quality of │
│                                                         the input file?      │
│                                                         [default: check-qc]  │
│    --references                                 <str>   Folder made by       │
│                                                         `bedboss fill-stats  │
│                                                         prep`. Without it,   │
│                                                         or in lite mode, GC  │
│                                                         content, TSS         │
│                                                         distance and genomic │
│                                                         partitions are left  │
│                                                         out.                 │
│                                                         [env var:            │
│                                                         BEDBOSS_REFERENCES]  │
│    --force-overwrite    --no-force-overwrite    <bool>  Force overwrite the  │
│                                                         output files         │
│                                                         [default:            │
│                                                         no-force-overwrite]  │
│    --update             --no-update             <bool>  Update existing      │
│                                                         records              │
│                                                         [default: no-update] │
│    --upload-qdrant      --no-upload-qdrant      <bool>  Upload to Qdrant     │
│                                                         [default:            │
│                                                         upload-qdrant]       │
│    --upload-s3          --no-upload-s3          <bool>  Upload to S3         │
│                                                         [default: upload-s3] │
│    --no-fail            --no-no-fail            <bool>  Do not fail on error │
│                                                         [default:            │
│                                                         no-no-fail]          │
│    --license-id                                 <str>   License ID           │
│                                                         [default:            │
│                                                         DUO:0000042]         │
│    --standardize-pep    --no-standardize-pep    <bool>  Standardize the PEP  │
│                                                         using bedMS          │
│                                                         [default:            │
│                                                         no-standardize-pep]  │
│    --lite               --no-lite               <bool>  Run the pipeline in  │
│                                                         lite mode.           │
│                                                         [default: no-lite]   │
│    --rerun              --no-rerun              <bool>  Rerun already        │
│                                                         processed samples    │
│                                                         [default: no-rerun]  │
│    --multi              --no-multi              <bool>  Run multiple samples │
│                                                         [default: no-multi]  │
│    --recover            --no-recover            <bool>  Recover from         │
│                                                         previous run         │
│                                                         [default: recover]   │
│    --dirty              --no-dirty              <bool>  Run without removing │
│                                                         existing files       │
│                                                         [default: no-dirty]  │
│    --slurm-template                             <str>   Path to a custom     │
│                                                         sbatch template. See │
│                                                         bedboss/bedboss_hpc… │
│                                                         for placeholders.    │
│    --slurm-account                              <str>   SLURM --account      │
│                                                         [default: shefflab]  │
│    --slurm-partition                            <str>   SLURM --partition    │
│                                                         [default: standard]  │
│    --slurm-time                                 <str>   SLURM --time         │
│                                                         [default: 72:00:00]  │
│    --slurm-mem                                  <str>   SLURM --mem (MB)     │
│                                                         [default: 60000]     │
│    --slurm-cpus                                 <int>   SLURM                │
│                                                         --cpus-per-task      │
│                                                         [default: 4]         │
│    --slurm-ntasks                               <int>   SLURM --ntasks       │
│                                                         [default: 2]         │
│    --dry-run            --no-dry-run            <bool>  Split and write      │
│                                                         sbatch files but do  │
│                                                         not submit.          │
│                                                         [default:            │
│                                                         no-dry-run]          │
│    --help                                       <bool>  Show this message    │
│                                                         and exit.            │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss run-pep-hpc-status --help`
```console

 Usage: bedboss run-pep-hpc-status [OPTIONS]                                    
                                                                                
 Show status of a run-pep-hpc workdir.                                          
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --workdir        <str>   Working directory created by run-pep-hpc.        │
│                             [required]                                       │
│    --help           <bool>  Show this message and exit.                      │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss reprocess-all --help`
```console

 Usage: bedboss reprocess-all [OPTIONS]                                         
                                                                                
 Run unprocessed files or reprocess them. Currently, only hg38, hg19, and mm10  
 genomes are supported.                                                         
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                    <str>   Path to the bedbase config    │
│                                                file                          │
│                                                [required]                    │
│ *  --outfolder                         <str>   Path to the output folder     │
│                                                [required]                    │
│    --limit                             <int>   Limit the number of files to  │
│                                                reprocess                     │
│                                                [default: 100]                │
│    --lite              --no-lite       <bool>  Run the pipeline in lite      │
│                                                mode.                         │
│                                                [default: no-lite]            │
│    --references                        <str>   Folder made by `bedboss       │
│                                                fill-stats prep`. Without it, │
│                                                or in lite mode, GC content,  │
│                                                TSS distance and genomic      │
│                                                partitions are left out.      │
│                                                [env var: BEDBOSS_REFERENCES] │
│    --no-fail           --no-no-fail    <bool>  Do not fail on error          │
│                                                [default: no-fail]            │
│    --help                              <bool>  Show this message and exit.   │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss reprocess-one --help`
```console

 Usage: bedboss reprocess-one [OPTIONS]                                         
                                                                                
 Run unprocessed file, or reprocess it [Only 1 file]                            
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                    <str>   Path to the bedbase config    │
│                                                file                          │
│                                                [required]                    │
│ *  --outfolder                         <str>   Path to the output folder     │
│                                                [required]                    │
│ *  --identifier                        <str>   Identifier of the bed file    │
│                                                [required]                    │
│    --lite              --no-lite       <bool>  Run the pipeline in lite      │
│                                                mode.                         │
│                                                [default: no-lite]            │
│    --references                        <str>   Folder made by `bedboss       │
│                                                fill-stats prep`. Without it, │
│                                                or in lite mode, GC content,  │
│                                                TSS distance and genomic      │
│                                                partitions are left out.      │
│                                                [env var: BEDBOSS_REFERENCES] │
│    --multi             --no-multi      <bool>  Run multiple samples          │
│                                                [default: multi]              │
│    --recover           --no-recover    <bool>  Recover from previous run     │
│                                                [default: recover]            │
│    --dirty             --no-dirty      <bool>  Run without removing existing │
│                                                files                         │
│                                                [default: no-dirty]           │
│    --help                              <bool>  Show this message and exit.   │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss reprocess-bedset --help`
```console

 Usage: bedboss reprocess-bedset [OPTIONS]                                      
                                                                                
 Reprocess a bedset                                                             
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                    <str>   Path to the bedbase config    │
│                                                file                          │
│                                                [required]                    │
│ *  --outfolder                         <str>   Path to the output folder     │
│                                                [required]                    │
│ *  --identifier                        <str>   Bedset ID [required]          │
│    --no-fail           --no-no-fail    <bool>  Do not fail on error          │
│                                                [default: no-fail]            │
│    --help                              <bool>  Show this message and exit.   │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss make-bed --help`
```console

 Usage: bedboss make-bed [OPTIONS]                                              
                                                                                
 Create a bed files from a  file                                                
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --input-file                        <str>   Path to the input file        │
│                                                [required]                    │
│ *  --input-type                        <str>   Type of the input file.       │
│                                                Options are: bigwig,          │
│                                                bedgraph, bed, bigbed, wig    │
│                                                [required]                    │
│ *  --outfolder                         <str>   Path to the output folder     │
│                                                [required]                    │
│ *  --genome                            <str>   Genome name. Example: 'hg38'  │
│                                                [required]                    │
│    --narrowpeak     --no-narrowpeak    <bool>  Is the input file a           │
│                                                narrowpeak file?              │
│                                                [default: no-narrowpeak]      │
│    --chrom-sizes                       <str>   Path to the chrom sizes file  │
│    --multi          --no-multi         <bool>  Run multiple samples          │
│                                                [default: no-multi]           │
│    --recover        --no-recover       <bool>  Recover from previous run     │
│                                                [default: recover]            │
│    --dirty          --no-dirty         <bool>  Run without removing existing │
│                                                files                         │
│                                                [default: no-dirty]           │
│    --help                              <bool>  Show this message and exit.   │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss make-bigbed --help`
```console

 Usage: bedboss make-bigbed [OPTIONS]                                           
                                                                                
 Create a bigbed files form a bed file                                          
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bed-file         <str>   Path to the input file [required]              │
│ *  --outfolder        <str>   Path to the output folder [required]           │
│ *  --genome           <str>   Genome name. Example: 'hg38' [required]        │
│    --help             <bool>  Show this message and exit.                    │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss run-stats --help`
```console

 Usage: bedboss run-stats [OPTIONS]                                             
                                                                                
 Create the statistics for a single bed file.                                   
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bed-file          <str>   Path to the bed file [required]               │
│ *  --genome            <str>   Genome name. Example: 'hg38' [required]       │
│ *  --outfolder         <str>   Folder for `<bed file>.stats.json` [required] │
│    --references        <str>   Folder made by `bedboss fill-stats prep`.     │
│                                Without it, or in lite mode, GC content, TSS  │
│                                distance and genomic partitions are left out. │
│                                [env var: BEDBOSS_REFERENCES]                 │
│    --help              <bool>  Show this message and exit.                   │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss reindex --help`
```console

 Usage: bedboss reindex [OPTIONS]                                               
                                                                                
 Reindex the bedbase database and insert all files to the qdrant database.      
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                  <str>   Path to the bedbase config file │
│                                              [required]                      │
│    --purge             --no-purge    <bool>  Purge existing index before     │
│                                              reindexing. To continue a       │
│                                              reindex that stopped, run it    │
│                                              again without --purge, or with  │
│                                              it if the purge itself did not  │
│                                              finish                          │
│                                              [default: no-purge]             │
│    --batch                           <int>   Number of items to upload in    │
│                                              one batch                       │
│                                              [default: 1000]                 │
│    --help                            <bool>  Show this message and exit.     │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss reindex-text --help`
```console

 Usage: bedboss reindex-text [OPTIONS]                                          
                                                                                
 Reindex semantic (text) search.                                                
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                  <str>   Path to the bedbase config file │
│                                              [required]                      │
│    --purge             --no-purge    <bool>  Purge existing index before     │
│                                              reindexing. To continue a       │
│                                              reindex that stopped, run it    │
│                                              again without --purge, or with  │
│                                              it if the purge itself did not  │
│                                              finish                          │
│                                              [default: no-purge]             │
│    --batch                           <int>   Number of items to upload in    │
│                                              one batch                       │
│                                              [default: 1000]                 │
│    --help                            <bool>  Show this message and exit.     │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss make-bedset --help`
```console

 Usage: bedboss make-bedset [OPTIONS]                                           
                                                                                
 Create a bedset from a pep file, and insert it to the bedbase database.        
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --pep                                        <str>   PEP file. Local or   │
│                                                         remote path          │
│                                                         [required]           │
│ *  --outfolder                                  <str>   Path to the output   │
│                                                         folder               │
│                                                         [required]           │
│ *  --bedbase-config                             <str>   Path to the bedbase  │
│                                                         config file          │
│                                                         [required]           │
│ *  --bedset-name                                <str>   Name of the bedset   │
│                                                         [required]           │
│    --force-overwrite    --no-force-overwrite    <bool>  Force overwrite the  │
│                                                         output files         │
│                                                         [default:            │
│                                                         no-force-overwrite]  │
│    --upload-s3          --no-upload-s3          <bool>  Upload to S3         │
│                                                         [default:            │
│                                                         no-upload-s3]        │
│    --no-fail            --no-no-fail            <bool>  Do not fail on error │
│                                                         [default:            │
│                                                         no-no-fail]          │
│    --help                                       <bool>  Show this message    │
│                                                         and exit.            │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss init-config --help`
```console

 Usage: bedboss init-config [OPTIONS]                                           
                                                                                
 Initialize the new, sample configuration file                                  
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --outfolder        <str>   Path to the output folder [required]           │
│    --help             <bool>  Show this message and exit.                    │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss delete-bed --help`
```console

 Usage: bedboss delete-bed [OPTIONS]                                            
                                                                                
 Delete bed from the bedbase database                                           
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --sample-id        <str>   Sample ID [required]                           │
│ *  --config           <str>   Path to the bedbase config file [required]     │
│    --help             <bool>  Show this message and exit.                    │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss delete-bedset --help`
```console

 Usage: bedboss delete-bedset [OPTIONS]                                         
                                                                                
 Delete BedSet from the bedbase database                                        
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --identifier        <str>   BedSet ID [required]                          │
│ *  --config            <str>   Path to the bedbase config file [required]    │
│    --help              <bool>  Show this message and exit.                   │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss tokenize-bed --help`
```console

 Usage: bedboss tokenize-bed [OPTIONS]                                          
                                                                                
 Tokenize a bedfile                                                             
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bed-id                              <str>   Path to the bed file        │
│                                                  [required]                  │
│ *  --universe-id                         <str>   Universe ID [required]      │
│    --cache-folder                        <str>   Path to the cache folder    │
│    --add-to-db         --no-add-to-db    <bool>  Add the tokenized bed file  │
│                                                  to the bedbase database     │
│                                                  [default: no-add-to-db]     │
│    --bedbase-config                      <str>   Path to the bedbase config  │
│                                                  file                        │
│    --overwrite         --no-overwrite    <bool>  Overwrite the existing      │
│                                                  tokenized bed file          │
│                                                  [default: no-overwrite]     │
│    --help                                <bool>  Show this message and exit. │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss delete-tokenized --help`
```console

 Usage: bedboss delete-tokenized [OPTIONS]                                      
                                                                                
 Delete tokenized bed file                                                      
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --universe-id        <str>   Universe ID [required]                       │
│ *  --bed-id             <str>   Bed ID [required]                            │
│    --config             <str>   Path to the bedbase config file              │
│    --help               <bool>  Show this message and exit.                  │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss convert-universe --help`
```console

 Usage: bedboss convert-universe [OPTIONS]                                      
                                                                                
 Convert bed file to universe                                                   
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bed-id        <str>   Path to the bed file [required]                   │
│ *  --config        <str>   Path to the bedbase config file [required]        │
│    --method        <str>   Method used to create the universe                │
│    --bedset        <str>   Bedset used to create the universe                │
│    --help          <bool>  Show this message and exit.                       │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss fill-stats prep --help`
```console

 Usage: bedboss fill-stats prep [OPTIONS]                                       
                                                                                
 Build the reference files for one genome.                                      
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --genome            <str>   Genome name as in BEDbase, e.g. hg38          │
│                                [required]                                    │
│ *  --fasta             <path>  Genome FASTA, plain or gzipped; not           │
│                                hard-masked                                   │
│                                [required]                                    │
│ *  --gtf               <path>  Gene annotation GTF, plain or gzipped         │
│                                [required]                                    │
│ *  --references        <path>  Reference folder; files go in a subfolder     │
│                                named after the genome                        │
│                                [required]                                    │
│    --help              <bool>  Show this message and exit.                   │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss fill-stats list --help`
```console

 Usage: bedboss fill-stats list [OPTIONS]                                       
                                                                                
 List BED files that have no full statistics, newest first. Only reads the      
 database.                                                                      
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                       <path>            Path to the      │
│                                                             bedbase config   │
│                                                             file             │
│                                                             [required]       │
│ *  --output                               <path>            File to write:   │
│                                                             id<TAB>genome    │
│                                                             [required]       │
│    --genomes                              <str>             Genomes,         │
│                                                             separated by     │
│                                                             commas; - for    │
│                                                             files without a  │
│                                                             reference        │
│                                                             [default:        │
│                                                             hg38,hg19,mm10,… │
│    --include-compl…    --no-include-c…    <bool>            Also list files  │
│                                                             that already     │
│                                                             have the         │
│                                                             statistics       │
│                                                             [default:        │
│                                                             no-include-comp… │
│    --failures                             <path>            Failures file;   │
│                                                             skip ids that    │
│                                                             failed on 3      │
│                                                             dates            │
│    --limit                                <int range>       List at most     │
│                                           [x>=1]            this many        │
│    --help                                 <bool>            Show this        │
│                                                             message and      │
│                                                             exit.            │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss fill-stats run --help`
```console

 Usage: bedboss fill-stats run [OPTIONS]                                        
                                                                                
 Calculate the statistics of the listed files. Does not use the database. Run   
 it again with the same --out to continue where it stopped.                     
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --ids               <path>              File from `list`: id<TAB>genome   │
│                                            [required]                        │
│ *  --references        <path>              Folder made by `prep` [required]  │
│    --bed-cache         <path>              Folder with                       │
│                                            <id[0]>/<id[1]>/<id>.bed.gz. It   │
│                                            is only read; missing files are   │
│                                            downloaded to --out and deleted   │
│                                            after use                         │
│ *  --out               <path>              Folder for the results and        │
│                                            failures files                    │
│                                            [required]                        │
│    --workers           <int range> [x>=1]  Number of worker processes        │
│                                            [default: 1]                      │
│    --help              <bool>              Show this message and exit.       │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss fill-stats save --help`
```console

 Usage: bedboss fill-stats save [OPTIONS]                                       
                                                                                
 Write the results of `run` to the database. Files that already have statistics 
 are left alone. Saving twice changes nothing.                                  
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                    <path>  Path to the bedbase config    │
│                                                file                          │
│                                                [required]                    │
│ *  --results                           <path>  The --out folder of `run`     │
│                                                [required]                    │
│    --dry-run           --no-dry-run    <bool>  Only show what would be saved │
│                                                [default: no-dry-run]         │
│    --replace           --no-replace    <bool>  Also overwrite statistics     │
│                                                that are already stored       │
│                                                [default: no-replace]         │
│    --after                             <str>   Continue after this id. One   │
│                                                run saves at most 100,000     │
│                                                files, and prints the id to   │
│                                                continue after                │
│    --help                              <bool>  Show this message and exit.   │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss fill-stats blank --help`
```console

 Usage: bedboss fill-stats blank [OPTIONS]                                      
                                                                                
 Clear the GC content, TSS distance and partitions of files whose listed        
 species does not fit their genome name. The region count and the mean width    
 are kept. `restore` undoes it.                                                 
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                    <path>  Path to the bedbase config    │
│                                                file                          │
│                                                [required]                    │
│ *  --backup                            <path>  CSV file for the old values,  │
│                                                for `restore`. Must not       │
│                                                exist.                        │
│                                                [required]                    │
│    --genomes                           <str>   Genomes, separated by commas; │
│                                                - for files without a         │
│                                                reference                     │
│                                                [default: hg38,hg19,mm10,-]   │
│    --dry-run           --no-dry-run    <bool>  Write the backup and count,   │
│                                                but change nothing            │
│                                                [default: no-dry-run]         │
│    --help                              <bool>  Show this message and exit.   │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss fill-stats restore --help`
```console

 Usage: bedboss fill-stats restore [OPTIONS]                                    
                                                                                
 Put back the statistics that `blank` cleared. A file that has statistics again 
 is left alone.                                                                 
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                    <path>  Path to the bedbase config    │
│                                                file                          │
│                                                [required]                    │
│ *  --backup                            <path>  The CSV file that `blank`     │
│                                                wrote                         │
│                                                [required]                    │
│    --dry-run           --no-dry-run    <bool>  Only show what would be       │
│                                                restored                      │
│                                                [default: no-dry-run]         │
│    --help                              <bool>  Show this message and exit.   │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss fill-stats nightly --help`
```console

 Usage: bedboss fill-stats nightly [OPTIONS]                                    
                                                                                
 List, run and save the newest files without statistics.                        
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --bedbase-config                 <path>              Path to the bedbase  │
│                                                         config file          │
│                                                         [required]           │
│ *  --references                     <path>              Folder made by       │
│                                                         `prep`               │
│                                                         [required]           │
│    --bed-cache                      <path>              Folder with          │
│                                                         <id[0]>/<id[1]>/<id… │
│                                                         only read            │
│ *  --state                          <path>              Folder for the       │
│                                                         history and failures │
│                                                         [required]           │
│    --genomes                        <str>               Genomes, separated   │
│                                                         by commas; - for     │
│                                                         files without a      │
│                                                         reference            │
│                                                         [default:            │
│                                                         hg38,hg19,mm10,-]    │
│    --limit                          <int range> [x>=1]  Try at most this     │
│                                                         many files           │
│                                                         [default: 10000]     │
│    --workers                        <int range> [x>=1]  Number of worker     │
│                                                         processes            │
│                                                         [default: 1]         │
│    --save              --no-save    <bool>              Write the results to │
│                                                         the database         │
│                                                         [default: save]      │
│    --help                           <bool>              Show this message    │
│                                                         and exit.            │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss update-genomes --help`
```console

 Usage: bedboss update-genomes [OPTIONS]                                        
                                                                                
 Update reference genomes in the database                                       
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --config        <str>   Path to the bedbase config file [required]        │
│    --help          <bool>  Show this message and exit.                       │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss download-umap --help`
```console

 Usage: bedboss download-umap [OPTIONS]                                         
                                                                                
 Download UMAP                                                                  
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --config                <str>   Path to the bedbase config file           │
│                                    [required]                                │
│ *  --output-file           <str>   Path to the output json file where UMAP   │
│                                    embeddings will be saved. (*Python        │
│                                    version will be added to the filename)    │
│                                    [required]                                │
│    --n-components          <int>   Number of UMAP components [default: 2]    │
│    --plot-name             <str>   Name of the plot file                     │
│    --plot-label            <str>   Label for the plot                        │
│    --top-assays            <int>   Number of top assays to include           │
│                                    [default: 15]                             │
│    --top-cell-lines        <int>   Number of top cell lines to include       │
│                                    [default: 15]                             │
│    --method                <str>   Dimensionality reduction method to use.   │
│                                    Options: 'umap', 'pca', or 'tsne'. Needs  │
│                                    the umap extra: pip install 'bedboss'.    │
│                                    [default: umap]                           │
│    --output-format         <str>   Output format: 'json', 'parquet', or      │
│                                    'both'                                    │
│                                    [default: parquet]                        │
│    --help                  <bool>  Show this message and exit.               │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss update-umap-metadata --help`
```console

 Usage: bedboss update-umap-metadata [OPTIONS]                                  
                                                                                
 Update UMAP parquet metadata without regenerating geometry                     
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ *  --config             <str>   Path to the bedbase config file [required]   │
│ *  --output-path        <str>   Path to write parquet file (without          │
│                                 extension)                                   │
│                                 [required]                                   │
│    --geometry           <str>   Path to existing geometry Parquet (to read   │
│                                 bed IDs). If not provided, fetches IDs from  │
│                                 Qdrant.                                      │
│    --help               <bool>  Show this message and exit.                  │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss check-requirements --help`
```console

 Usage: bedboss check-requirements [OPTIONS]                                    
                                                                                
 Check if the tools that bedboss needs are installed                            
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ --help        <bool>  Show this message and exit.                            │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss verify-config --help`
```console

 Usage: bedboss verify-config [OPTIONS] {config}                                
                                                                                
 Verify configuration file                                                      
                                                                                
╭─ Arguments ──────────────────────────────────────────────────────────────────╮
│ *    config      <str>  Path to the bedbase config file [required]           │
╰──────────────────────────────────────────────────────────────────────────────╯
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ --help        <bool>  Show this message and exit.                            │
╰──────────────────────────────────────────────────────────────────────────────╯

```

## `bedboss get-commands --help`
```console

 Usage: bedboss get-commands [OPTIONS]                                          
                                                                                
 Get available commands                                                         
                                                                                
╭─ Options ────────────────────────────────────────────────────────────────────╮
│ --help        <bool>  Show this message and exit.                            │
╰──────────────────────────────────────────────────────────────────────────────╯

```

