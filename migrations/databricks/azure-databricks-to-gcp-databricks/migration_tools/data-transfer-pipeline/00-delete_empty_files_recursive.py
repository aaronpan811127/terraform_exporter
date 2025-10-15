# Databricks notebook source
def delete_empty_files_recursive(base_path, debug=False):
    """
    Recursively lists all files and directories in the given base path.
    
    Args:
    base_path (str): The base path to start listing files and directories.
    
    Returns:
    list: A list of deleted FileInfo object of all files and directories.
    """
    all_deleted_files = []
    
    def recursive_cleanup(path):
        file_list = dbutils.fs.ls(path)
        # Filter the list to include only those objects whose names exist without "/" at the end and have a corresponding object with "/" at the end
        file_list_to_delete = [file_info for file_info in file_list if not file_info.name.endswith('/') and (file_info.name + '/') in [obj.name for obj in file_list]]
        for file in file_list_to_delete:
            dbutils.fs.rm(file.path)
            all_deleted_files.append(file)
            if debug:
                print("Deleted:", file.path)
        
        file_list = dbutils.fs.ls(path)
        for item in file_list:
            if item.isDir():
                recursive_cleanup(item.path)
    
    recursive_cleanup(base_path)
    
    return all_deleted_files
