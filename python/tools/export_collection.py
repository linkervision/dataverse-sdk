import argparse
import asyncio
import os

from dataverse_sdk.apis.backend import AsyncBackendAPI
from dataverse_sdk.constants import DataverseHost
from dataverse_sdk.export.collection import CollectionExporter


def export_collection_to_local(
    host: str,
    email: str,
    password: str,
    service_id: str,
    collection_id: int,
    target_folder: str = "./",
):
    if not os.path.exists(target_folder):
        raise OSError(f"target folder: {target_folder} not exists")

    if not os.access(target_folder, os.W_OK):
        print(f"Write permission denied: {target_folder}")
        raise OSError(f"write permission denied {target_folder}")

    client = AsyncBackendAPI(
        host=host,
        email=email,
        password=password,
        service_id=service_id,
    )
    exporter = CollectionExporter(
        async_api=client,
        target_folder=os.path.join(target_folder, f"collection_{collection_id}"),
    )
    asyncio.run(exporter.export(collection_id=collection_id))


def make_parser():
    parser = argparse.ArgumentParser("Export Collection data")
    parser.add_argument(
        "-host",
        "--host",
        required=True,
        type=str,
        help="the host url of the dataverse site",
        default=DataverseHost.STAGING.value,
    )
    parser.add_argument(
        "-s",
        "--service_id",
        required=True,
        type=str,
        help="The service id of the dataverse you want to connect",
    )
    parser.add_argument(
        "-e",
        "--email",
        required=True,
        type=str,
        help="the email account of your dataverse workspace",
    )
    parser.add_argument(
        "-p",
        "--password",
        required=True,
        type=str,
        help="the password of your dataverse workspace",
    )
    parser.add_argument(
        "-collection",
        "--collection_id",
        type=int,
        required=True,
        help="The collection id you want to export",
    )
    parser.add_argument(
        "--target_folder",
        type=str,
        default="./",
        help="the local folder to save the exported collection",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = make_parser()

    export_collection_to_local(
        host=args.host,
        email=args.email,
        password=args.password,
        service_id=args.service_id,
        collection_id=args.collection_id,
        target_folder=args.target_folder,
    )
