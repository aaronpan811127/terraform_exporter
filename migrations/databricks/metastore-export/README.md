Folder Contents:
- `lib.py`: common functions/classes used by scripts in this folder
- `exportoer-bronze`: exports current catalogs HSM information (works both on 6.4 LTS and 11.3LTS):
  - version of spark
  - catalog/db/table names
  - output of `describe extended`
  - output of `show create table`
  - output of `show create table as serde` - for legacy HIVE Table stuff

  output possibly differs between spark versions:
  - spark 2.x, `show create table` was mixing hive serde provider output and native spark table provider (see describe_extended['Provider'] column for type of provider used to handle the table)
  - since version 3.x the are two seperate commands, but only one can be trusted
    - if `describe_extended['Provider'] == 'hive'`, then the serde command gives carbon copy output of stored table, while the non serde command would give converted table, which might be having wrong information (missing seperators for CSV for example)
    - otherwise, output is the same
- `compute-silver.py`: masages data from bronze-exported table (generated from script above) and:
  - picks up latest information per table, per spark table across all the exports
  - computes template columns containning the "create table {db_name}.{table_name} .... location {location}", to make side by side comparisons easier
  - handles 6.4 / 11.3 ambiguous output of `show create table[as serde]`
- `export-ddls-to-git.py`: reads data from compute-silver table and creates DDL `DROP TABLE IF EXISTS; CREATE TABLE ...` scripts of each of them as files in GIT. Only works when ran in git mode, and arbitrary files in git are enabled on a workspace. Note that due to *bug/missing feature* the `.sql` files will be created alongside notebooks, having the same names, hence it's required to delete the previously created files before running this command to not get errors when checking in changes into git.