import asyncio
import errno
import json
import logging
import os
from typing import Optional

import aiofiles
import aiohttp
from tqdm import tqdm
from visionai_data_format.utils.common import ANNOT_PATH

from ..apis.backend import AsyncBackendAPI
from ..utils.utils import chunks
from .constant import BATCH_SIZE, MAX_CONCURRENT_DOWNLOADS, ExportFormat
from .utils import convert_to_bytes
from .vqa import LLAVA_ANNOTATION_FILE, ExportLLaVA

logger = logging.getLogger(__name__)

SOURCES_FILE = "sources.json"
SNAPSHOT_FILE_KEYS = ("image_mapping_file", "annotation_files")
# Once the disk is full every later write fails too, so these stop the export
DISK_FULL_ERRNOS = {
    getattr(errno, name) for name in ("ENOSPC", "EDQUOT") if hasattr(errno, name)
}


class CollectionExporter:
    def __init__(self, async_api: AsyncBackendAPI, target_folder: str):
        self.curation_api: AsyncBackendAPI = async_api
        self.target_folder: str = target_folder

    async def export(self, collection_id: int) -> None:
        manifest: dict = await self.get_snapshot_json(collection_id)
        if manifest.get("format") != ExportFormat.LLAVA:
            raise ValueError(
                f"Unsupported collection snapshot format {manifest.get('format')!r}, "
                "please upgrade dataverse-sdk"
            )
        image_mapping: list[dict] = await self.get_snapshot_json(
            collection_id, manifest["image_mapping_file"]
        )
        image_sources = {row["image"]: row["source"] for row in image_mapping}
        items: list[dict] = []
        for annotation_file in manifest["annotation_files"]:
            items.extend(await self.get_snapshot_json(collection_id, annotation_file))
        sources = await self.get_sources(collection_id, manifest)

        image_downloader = ExportLLaVA()
        llava_items: list[dict] = []
        failed_datarow_ids: list[int] = []
        semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)
        async with aiohttp.ClientSession() as session:
            with tqdm(
                total=len(items), desc="Downloading images", unit="file"
            ) as progress_bar:
                for batch in chunks(items, BATCH_SIZE):
                    results = await image_downloader.download_batch(
                        session,
                        semaphore,
                        [
                            {
                                "url": image_sources[item["image"]],
                                "unique_file_name": item["image"],
                            }
                            for item in batch
                        ],
                    )
                    saved = await asyncio.gather(
                        *(self.write_image(data, path) for data, path in results)
                    )
                    written_files = {
                        os.path.basename(path)
                        for (_, path), ok in zip(results, saved)
                        if ok
                    }
                    progress_bar.update(len(batch))
                    for item in batch:
                        if item["image"] in written_files:
                            # number the exported items without gaps, as the Data Slice LLaVA export does
                            item["id"] = f"{len(llava_items):012d}"
                            llava_items.append(item)
                        else:
                            failed_datarow_ids.append(item["meta"]["datarow_id"])

        if items and not llava_items:
            raise RuntimeError(
                f"None of the {len(items)} images could be downloaded or saved, "
                "so nothing was exported"
            )
        if failed_datarow_ids:
            logger.warning(
                f"Skip {len(failed_datarow_ids)} items whose image failed to download or save, "
                f"see export.failed_datarow_ids in {SOURCES_FILE}"
            )
        sources["export"] = {
            "image_count": len(llava_items),
            "failed_datarow_ids": failed_datarow_ids,
        }
        await self.write_file(
            convert_to_bytes(json.dumps(llava_items, ensure_ascii=False)),
            os.path.join(ANNOT_PATH, LLAVA_ANNOTATION_FILE),
        )
        await self.write_file(
            convert_to_bytes(json.dumps(sources, ensure_ascii=False, indent=2)),
            SOURCES_FILE,
        )
        print(f"Exported {len(llava_items)} images to {self.target_folder}")

    async def write_image(self, data: bytes, path: str) -> bool:
        """Write an image, returning False instead of raising if this one file can't be written"""
        try:
            await self.write_file(data, path)
        except OSError as e:
            if e.errno in DISK_FULL_ERRNOS:
                raise
            logger.warning(f"Skip image {path}: failed to save it: {e}")
            return False
        return True

    async def write_file(self, data: bytes, path: str) -> None:
        file_path = os.path.join(self.target_folder, path)
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        async with aiofiles.open(file_path, "wb") as f:
            await f.write(data)

    async def get_snapshot_json(self, collection_id: int, file: Optional[str] = None):
        return json.loads(
            await self.curation_api.get_collection_snapshot_file(
                collection_id=collection_id, file=file
            )
        )

    async def get_sources(self, collection_id: int, manifest: dict) -> dict:
        collection: dict = await self.curation_api.get_collection(
            collection_id=collection_id
        )
        dataslices: list[dict] = await self.curation_api.list_collection_dataslices(
            collection_id=collection_id
        )
        return {
            "collection": {
                key: collection[key]
                for key in ("id", "name", "created_by", "created_at", "expires_at")
            },
            "snapshot": {
                key: value
                for key, value in manifest.items()
                if key not in SNAPSHOT_FILE_KEYS
            },
            "dataslices": dataslices,
        }
