# How to install dependencies

R is not needed. All statistics are calculated with gtars, which is installed together with bedboss.

GC content, TSS distance and genomic partitions need reference files of the genome. Build them once per genome:

```bash
bedboss fill-stats prep --help
```

Then give the folder to the upload commands with `--references`, or set the environment variable `BEDBOSS_REFERENCES`. Without it, these statistics are left out.

## How to install genomic interval region conversion tools

- **bedToBigBed**: http://hgdownload.soe.ucsc.edu/admin/exe/linux.x86_64/bedToBigBed
- **bigBedToBed**: http://hgdownload.cse.ucsc.edu/admin/exe/linux.x86_64/bigBedToBed
- **bigWigToBedGraph**: http://hgdownload.cse.ucsc.edu/admin/exe/linux.x86_64/bigWigToBedGraph
- **wigToBigWig**: http://hgdownload.cse.ucsc.edu/admin/exe/linux.x86_64/wigToBigWig
