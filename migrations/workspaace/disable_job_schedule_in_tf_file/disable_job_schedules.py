import sys
import logging
import os

# Setting up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def comment_job_schedules(filename):
    """
    This function comments out job schedules in a Terraform configuration file.
    """
    try:
        parent_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
        os.chdir(parent_dir)

        # Construct the full path to the input file
        inputFile = os.path.join(parent_dir, filename)

        with open(inputFile, 'r') as file:
            lines = file.readlines()

        comment_flag = False
        with open(inputFile, 'w') as file:
            for line in lines:
                if 'schedule {' in line:
                    comment_flag = True
                if comment_flag:
                    line = '# ' + line.strip() + '\n'
                if '}' in line and comment_flag:
                    comment_flag = False
                file.write(line)

        logger.info(f"Job schedules commented out in file: {inputFile}")

    except FileNotFoundError:
        logger.error(f"File '{inputFile}' not found.")
        sys.exit(1)
    except Exception as e:
        logger.error(f"An unexpected error occurred while processing the file '{inputFile}': {e}")
        sys.exit(1)

if __name__ == '__main__':
    if len(sys.argv) != 2:
        print("Usage: python script.py <filename>")
        sys.exit(1)
    filename = sys.argv[1]
    comment_job_schedules(filename)