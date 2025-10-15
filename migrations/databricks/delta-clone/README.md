Folder Contents:
- `lib.py`: common functions/classes used by scripts in this folder
- `exporter-bronze-delta-info.py`: multi threaded `delta detail <table name>` executor over all delta tables in provided source list (all delta tables from HMS by default). Results are saved to consolidated delta table for further analysis
- `single-table-tests.py`: single table executor of `delta clone`, mostly for testing and developing new features
- `multi-table-clone.py`: multi threaded executor of `delta clone`, metadata of results of cloning is written to consolidated storage
- `search-delta-tables-for-path`: performs folder walk though given path and returns list of delta tables that were found in all possible subpaths

Tested on 11.3 LTS, but it should work on all versions supporting `delta clone` command