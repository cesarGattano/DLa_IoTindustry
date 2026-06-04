import dotenv
from boto3.session import Session
import os
from botocore.exceptions import NoCredentialsError
import hashlib

dotenv.load_dotenv(".env.minio")
BUCKET_NAME = "raw"

# Set-up a session as data engineer
data_engineer_session = Session(
    aws_access_key_id=os.environ["MINIO_DATAING_USER"],
    aws_secret_access_key=os.environ["MINIO_DATAING_PASSWORD"],
)

# Start the S3 client
s3 = data_engineer_session.resource("s3", endpoint_url="http://localhost:9000")


def upload_file(file_path: str, file_name: str):
    """
    Uploads a file to a specified bucket in MinIO.

    Args:
        file_path (str): The local path of the file to be uploaded.
        file_name (str): The name to give the file in the bucket.

    Raises:
        NoCredentialsError: If the MinIO credentials are invalid.
        Exception: For any other errors that occur during the upload process.
    """
    try:
        # Upload the file to MinIO
        s3.Bucket(BUCKET_NAME).put_object(Key=file_name, Body=open(file_path, "rb"))
        print(f"File {file_name} uploaded successfully to {BUCKET_NAME}.")
    except NoCredentialsError:
        print("Error: Invalid credentials.")
    except Exception as e:
        print(f"An error occurred: {e}")


def upload_file(file_path: str, file_name: str):
    """
    Uploads a file to a specified bucket in MinIO.

    Args:
        file_path (str): The local path of the file to be uploaded.
        file_name (str): The name to give the file in the bucket.

    Raises:
        NoCredentialsError: If the MinIO credentials are invalid.
        Exception: For any other errors that occur during the upload process.
    """
    try:
        # Upload the file to MinIO
        s3.Bucket(BUCKET_NAME).put_object(Key=file_name, Body=open(file_path, "rb"))
        print(f"File {file_name} uploaded successfully to {BUCKET_NAME}.")
    except NoCredentialsError:
        print("Error: Invalid credentials.")
    except Exception as e:
        print(f"An error occurred: {e}")


def download_file(file_name: str, download_path: str):
    """
    Downloads a file from a specified bucket in MinIO.

    Args:
        file_name (str): The name of the file to download from the bucket.
        download_path (str): The local path where the file will be saved.

    Raises:
        s3.meta.client.exceptions.NoSuchKey: If the file does not exist in the bucket.
        Exception: For any other errors that occur during the download process.
    """
    try:
        # Download the file from MinIO
        obj = s3.Bucket(BUCKET_NAME).Object(file_name).get()
        with open(download_path, "wb") as f:
            f.write(obj["Body"].read())
        print(f"File {file_name} downloaded successfully to {download_path}.")
    except s3.meta.client.exceptions.NoSuchKey:
        print("Error: File not found.")
    except Exception as e:
        print(f"An error occurred: {e}")


def hash_file_md5(file_path: str) -> str:
    """
    Computes the MD5 hash of a file's content.

    Args:
        file_path (str): The path to the file to be hashed.

    Returns:
        str: The MD5 hash of the file content in hexadecimal format.
    """
    hash_md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    return hash_md5.hexdigest()


def upload_file_on_minio_and_check_integrity(file_path: str, file_name: str):
    """
    Uploads a file to MinIO and checks the integrity of the uploaded file by comparing MD5 hashes.

    Args:
        file_path (str): The local path of the file to be uploaded.
        file_name (str): The name to give the file in the bucket.

    Raises:
        NoCredentialsError: If the MinIO credentials are invalid.
        Exception: For any other errors that occur during the upload or integrity check process.
    """
    # Compute MD5 hash of the original file
    original_md5 = hash_file_md5(file_path)
    # Upload the file to MinIO
    upload_file(file_path, file_name)
    # Download the file back from MinIO to a temporary location
    tmp_download_path = f"data/download/tmp/{file_name.split('/')[-1]}"
    download_file(file_name, tmp_download_path)
    # Compute MD5 hash of the downloaded file
    downloaded_md5 = hash_file_md5(tmp_download_path)
    # Compare the MD5 hashes
    if original_md5 != downloaded_md5:
        print(f"Corrupted file during uploading process: {file_name}")
    else:
        print(f"File integrity verified for {file_name}.")
    # Clean up the temporary file
    os.remove(tmp_download_path)
    print("\n")


if __name__ == "__main__":
    file_path = "data/download/LineA_Stable_10K.csv"
    file_name = "production_lines/lineA/LineA_Stable_10K.csv"
    upload_file_on_minio_and_check_integrity(file_path, file_name)

    file_path = "data/download/LineB_Flux.csv"
    file_name = "production_lines/lineB/LineB_Flux.csv"
    upload_file_on_minio_and_check_integrity(file_path, file_name)

    file_path = "data/download/LineC_Turbulent.csv"
    file_name = "production_lines/lineC/LineC_Turbulent.csv"
    upload_file_on_minio_and_check_integrity(file_path, file_name)

    file_path = "data/download/LineD_SpikeControl.csv"
    file_name = "production_lines/lineD/LineD_SpikeControl.csv"
    upload_file_on_minio_and_check_integrity(file_path, file_name)

    file_path = "data/download/LineE_SmoothRun.csv"
    file_name = "production_lines/lineE/LineE_SmoothRun.csv"
    upload_file_on_minio_and_check_integrity(file_path, file_name)
