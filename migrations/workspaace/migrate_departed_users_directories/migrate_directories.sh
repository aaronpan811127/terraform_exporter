#!/bin/bash

# Check if the correct number of arguments is provided
if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <input_file> <local_path>"
    exit 1
fi

# Assign input parameters to variables
input_file="$1"
local_path="$2"

# Check if the input file exists
if [ ! -f "$input_file" ]; then
    echo "Error: File '$input_file' not found."
    exit 1
fi

# Process each line in the input file
while IFS= read -r line; do
    # Extract the path after 'databricks_directory. path=/Users/'
    case "$line" in
        databricks_directory.\ path=/Users/*)
            extracted_value="${line#databricks_directory. path=/Users/}"

            # Build and print the export_dir command
            export_command="databricks workspace export_dir /Workspace/Users/${extracted_value} ${local_path}/${extracted_value} --profile source --overwrite"
            echo "$export_command"
	    eval "$export_command"

            # Build and print the import_dir command
            import_command="databricks workspace import_dir ${local_path}/${extracted_value} /Workspace/Deported_Users/${extracted_value} --profile target --overwrite"
            echo "$import_command"
	    eval "$import_command"
            ;;
    esac
done < "$input_file"

