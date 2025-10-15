Folder Contents:
- `lib.py`: common functions/classes used by scripts in this folder
- `exporter-file-table-size.py`: multi threaded `%sh du -sh </dbfs/path/for/table>` executor over all non-delta/file tables in provided source list (all non-delta tables from HMS by default). Results are saved to consolidated delta table for further analysis
- `single-table-tests.py`: single table executor of `%sh rsync` folder cloning, mostly for testing and developing new features
- `multi-folder-clone.py`: multi threaded executor of `%sh rsync`, metadata of results of rsyncing/cloning is written to consolidated storage

Notes:
- Tested on 11.3 LTS, but it should work on all versions of DBR as it is basicaly using `rsync` command, which should be present on each dbr image