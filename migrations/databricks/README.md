# databricks-workspace-migration-tools
## Repo Contents
Folder list:
- `delta-clone:` scripts for cloning (using delta clone) single, or multiple (multi-threaded) delta tables 
- `file-clone`: scripts for cloning (using rsync) single, or multiple folders/files
- `metastore-analyze`: scripts for analysis of data created using `metastore-export` scripts
- `metastore-export`: scripts for extracting selected (or all) hive metastore databases into delta table format
- `migration-scripts`: rest api python wrapper, with examples of various migration extract / transform and load between arbitrary workspaces:
  - notebooks
  - scim users, groups, spns, and their group membership
  - clusteres & libraries
  - dbfs files
  - secret scopes
  - secret creation automation
  - mount points

File list:
- `common.py`: defintion of common data paths/locations in similar way how databricks academy does it in course material (via DA.* style variables)