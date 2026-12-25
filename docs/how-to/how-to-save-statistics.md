# How to save statistics to BEDbase

`bedboss fill-stats save` writes the results of `bedboss fill-stats run` to the BEDbase database. The database is small and serves bedbase.org at the same time, so save a large number of files in parts.

## Check the disk allowance before each part

AWS lets the database use its disk fast for a while, out of an allowance. Saving 100,000 files uses about 10% of it. When it is used up, bedbase.org and every other app on the database server become very slow.

```bash
aws cloudwatch get-metric-statistics --region us-east-1 --namespace AWS/RDS \
  --metric-name 'EBSByteBalance%' --period 300 --statistics Average \
  --dimensions Name=DBInstanceIdentifier,Value=databio-rds \
  --start-time "$(date -u -d '-15 min' +%FT%TZ)" --end-time "$(date -u +%FT%TZ)" \
  --query 'sort_by(Datapoints,&Timestamp)[-1].Average' --output text
```

This prints how much is left, in percent. Start a part only when it is **over 30**. If it is lower, wait: it fills up again by itself.

## Save the first part

```bash
bedboss fill-stats save --bedbase-config <path_to_bedbase_config> --results <folder_of_run>
```

One run saves at most 100,000 files, in the order of their ids. If files are left, it prints how many, and the id to continue after.

## Save the next part

Check the allowance again. Then run the same command with that id:

```bash
bedboss fill-stats save --bedbase-config <path_to_bedbase_config> --results <folder_of_run> --after <last_id>
```

## If it stops early

Before each batch, `save` asks bedbase.org for one file page. If that takes more than 3 seconds, it waits. If the page stays slow for ten minutes, it stops, prints the id to continue after, and exits with 1.

Every finished batch is saved, and nothing is half saved. Find out why bedbase.org is slow and check the allowance before you continue.

If you stop it yourself with Ctrl-C or `scancel`, take the id from the last line of the log that says `Finished the files up to <id>`. If you lost it, run the command without `--after`: files that are already saved are left alone, but it reads them all again.
