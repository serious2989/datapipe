"""
CSV Extractor — extracts data from CSV files or URLs.

Can load from local filesystem or fetch remote CSV via HTTP GET.
Returns a pandas DataFrame ready for transformation.
"""

import asyncio
import logging
from io import StringIO
from pathlib import Path
from typing import Any

import aiohttp
import pandas as pd

from app.base import BaseExtractor

logger = logging.getLogger(__name__)


class CsvExtractor(BaseExtractor):
    """Extract data from CSV sources."""

    def __init__(self, delimiter: str = ",", encoding: str = "utf-8", **kwargs: Any):
        super().__init__(name="csv_extractor")
        self.delimiter = delimiter
        self.encoding = encoding
        self.headers = kwargs.get("headers", {})

    def get_source_type(self) -> str:
        return "csv"

    def extract(self, file_path: str | None = None, url: str | None = None, **kwargs: Any) -> pd.DataFrame:
        """
        Extract data from a CSV file path or URL.

        Args:
            file_path: Local path to CSV file.
            url: Remote URL to fetch CSV from.
            **kwargs: Extra options passed to pd.read_csv.

        Returns:
            pandas DataFrame.

        Raises:
            ValueError: If neither file_path nor url is provided.
            FileNotFoundError: If file_path doesn't exist.
        """
        if not file_path and not url:
            raise ValueError("Provide either 'file_path' or 'url' parameter")

        csv_text = ""

        if file_path:
            logger.info(f"Reading CSV from local path: {file_path}")
            path = Path(file_path)
            if not path.exists():
                raise FileNotFoundError(f"CSV file not found: {file_path}")
            csv_text = path.read_text(encoding=self.encoding)

        elif url:
            logger.info(f"Fetching CSV from URL: {url}")
            csv_text = self._fetch_url(url)

        # Parse CSV into DataFrame
        df = pd.read_csv(StringIO(csv_text), delimiter=self.delimiter, encoding=self.encoding, **kwargs)

        # Clean up column names (strip whitespace, lowercase)
        df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]

        # Remove completely empty columns
        df.dropna(axis=1, how="all", inplace=True)

        logger.info(f"Extracted {len(df)} rows, {len(df.columns)} columns from CSV")
        return df

    async def extract_async(
        self,
        urls: list[str],
        batch_size: int = 100,
        **kwargs: Any,
    ) -> pd.DataFrame:
        """
        Fetch multiple CSVs concurrently and concatenate results.

        Args:
            urls: List of CSV URLs to fetch.
            batch_size: Rows per chunk before concatenation.
            **kwargs: Extra args for pd.read_csv.

        Returns:
            Combined DataFrame.
        """
        tasks = [self._fetch_and_parse(url, **kwargs) for url in urls]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        dfs = []
        errors = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                errors.append((urls[i], str(result)))
            else:
                dfs.append(result)

        if errors:
            for url, err in errors:
                logger.error(f"Failed to fetch {url}: {err}")

        if not dfs:
            logger.warning("No successful extractions")
            return pd.DataFrame()

        combined = pd.concat(dfs, ignore_index=True)
        logger.info(f"Combined {len(dfs)} files → {len(combined)} rows")
        return combined

    def _fetch_url(self, url: str) -> str:
        """Fetch a CSV file via synchronous HTTP GET."""
        import requests

        resp = requests.get(url, headers={**{"User-Agent": "DataPipe/1.0"}, **self.headers}, timeout=30)
        resp.raise_for_status()
        return resp.text

    async def _fetch_and_parse(self, url: str, **kwargs: Any) -> pd.DataFrame:
        """Asynchronously fetch and parse a single CSV URL."""
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers={**{"User-Agent": "DataPipe/1.0"}, **self.headers}) as resp:
                resp.raise_for_status()
                text = await resp.text()

        df = pd.read_csv(StringIO(text), **kwargs)
        return df


# Convenience function used by orchestrator
async def extract_csv_from_urls(urls: list[str]) -> pd.DataFrame:
    """Quick helper: extract from multiple CSV URLs concurrently."""
    extractor = CsvExtractor()
    return await extractor.extract_async(urls)
