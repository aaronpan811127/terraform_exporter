#!/bin/bash

# Function to print usage and exit
usage() {
    echo "Usage: $0 <source_s3_path> <destination_s3_path> [exclude_file]"
    echo "Example: $0 s3://source-bucket/path s3://destination-bucket/path exclude_folders.txt"
    exit 1
}

# Validate the number of arguments
if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    usage
fi

# Assign input arguments to variables
SOURCE_S3_PATH="$1"
DESTINATION_S3_PATH="$2"
EXCLUDE_FILE="$3"

# Validate AWS credentials
if [[ -z "$AWS_ACCESS_KEY_ID" || -z "$AWS_SECRET_ACCESS_KEY" ]]; then
    echo "Error: AWS credentials are not set. Please export AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY."
    exit 1
fi

# Initialize exclude parameters
EXCLUDE_PARAMS=""

# If exclude file is provided, validate it and build exclude parameters
if [[ -n "$EXCLUDE_FILE" ]]; then
    if [ ! -f "$EXCLUDE_FILE" ]; then
        echo "Error: Exclude file '$EXCLUDE_FILE' does not exist."
        exit 1
    fi

    while IFS= read -r folder; do
        # Skip empty lines or comments
        [[ -z "$folder" || "$folder" =~ ^# ]] && continue
        EXCLUDE_PARAMS+=" --exclude \"$folder\""
    done < "$EXCLUDE_FILE"
fi

# Perform the S3 sync
echo "Starting sync from $SOURCE_S3_PATH to $DESTINATION_S3_PATH..."
eval "aws s3 sync $SOURCE_S3_PATH $DESTINATION_S3_PATH $EXCLUDE_PARAMS"

if [ $? -eq 0 ]; then
    echo "Sync completed successfully."
else
    echo "Sync failed. Check the AWS CLI output for details."
    exit 1
fi

