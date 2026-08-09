#!/usr/bin/env python3
"""
Massive Async Web Crawler
High-performance asynchronous web crawler with politeness, error handling, and persistence.
"""

import asyncio
import aiohttp
import aiofiles
import json
import time
import re
import urllib.parse
from urllib.parse import urljoin, urlparse
from collections import defaultdict
from typing import Set, Dict, List, Optional, Tuple
from dataclasses import dataclass, asdict
from datetime import datetime
import argparse
import sys

# Optional dependencies for enhanced performance
try:
    import uvloop
    UVLOOP_AVAILABLE = True
except ImportError:
    UVLOOP_AVAILABLE = False

try:
    from fake_useragent import UserAgent
    FAKE_UA_AVAILABLE = True
except ImportError:
    FAKE_UA_AVAILABLE = False

try:
    import backoff
    BACKOFF_AVAILABLE = True
except ImportError:
    BACKOFF_AVAILABLE = False

try:
    from curl_cffi import requests as curl_requests
    CURL_CFFI_AVAILABLE = True
except ImportError:
    CURL_CFFI_AVAILABLE = False

from lxml import html


@dataclass
class CrawlConfig:
    """Configuration for the crawler."""
    start_urls: List[str]
    max_depth: int = 3
    max_urls: int = 10000
    max_concurrent_per_domain: int = 5
    max_concurrent_total: int = 100
    timeout: float = 30.0
    retry_attempts: int = 3
    retry_delay: float = 1.0
    use_proxies: bool = False
    proxy_list: List[str] = None
    use_uvloop: bool = True
    use_curl_cffi: bool = False
    output_file: str = "scraped_data.jsonl"
    visited_file: str = "visited.txt"
    excluded_extensions: List[str] = None
    allowed_domains: List[str] = None


@dataclass
class PageData:
    """Structured data extracted from a page."""
    url: str
    title: str
    paragraphs: List[str]
    links: List[str]
    timestamp: str
    depth: int
    status_code: int


class DomainLimiter:
    """Rate limiter per domain to ensure politeness."""
    
    def __init__(self, max_concurrent: int):
        self.max_concurrent = max_concurrent
        self.semaphores: Dict[str, asyncio.Semaphore] = {}
        self.lock = asyncio.Lock()
    
    async def acquire(self, domain: str):
        """Acquire a slot for the given domain."""
        async with self.lock:
            if domain not in self.semaphores:
                self.semaphores[domain] = asyncio.Semaphore(self.max_concurrent)
        return await self.semaphores[domain].acquire()
    
    def release(self, domain: str):
        """Release a slot for the given domain."""
        if domain in self.semaphores:
            self.semaphores[domain].release()


class MassiveCrawler:
    """High-performance asynchronous web crawler."""
    
    def __init__(self, config: CrawlConfig):
        self.config = config
        self.visited_urls: Set[str] = set()
        self.url_queue: asyncio.Queue = asyncio.Queue()
        self.domain_limiter = DomainLimiter(config.max_concurrent_per_domain)
        self.total_semaphore = asyncio.Semaphore(config.max_concurrent_total)
        self.stats = {
            'pages_scraped': 0,
            'errors': 0,
            'start_time': None,
            'last_update': None
        }
        self.session: Optional[aiohttp.ClientSession] = None
        self.ua = UserAgent() if FAKE_UA_AVAILABLE else None
        self.proxy_index = 0
        
        # Load previously visited URLs
        self._load_visited_urls()
    
    def _load_visited_urls(self):
        """Load previously visited URLs from disk for resume capability."""
        try:
            with open(self.config.visited_file, 'r', encoding='utf-8') as f:
                self.visited_urls = set(line.strip() for line in f if line.strip())
            print(f"Loaded {len(self.visited_urls)} previously visited URLs")
        except FileNotFoundError:
            print("No previous crawl data found, starting fresh")
    
    def _save_visited_url(self, url: str):
        """Append a visited URL to disk immediately."""
        with open(self.config.visited_file, 'a', encoding='utf-8') as f:
            f.write(f"{url}\n")
    
    def _get_domain(self, url: str) -> str:
        """Extract domain from URL."""
        parsed = urlparse(url)
        return parsed.netloc.lower()
    
    def _is_valid_url(self, url: str) -> bool:
        """Check if URL should be crawled based on filters."""
        if url in self.visited_urls:
            return False
        
        parsed = urlparse(url)
        
        # Check allowed domains
        if self.config.allowed_domains:
            if parsed.netloc.lower() not in [d.lower() for d in self.config.allowed_domains]:
                return False
        
        # Check excluded extensions
        if self.config.excluded_extensions:
            path_lower = parsed.path.lower()
            for ext in self.config.excluded_extensions:
                if path_lower.endswith(ext):
                    return False
        
        # Only allow HTTP/HTTPS
        if parsed.scheme not in ('http', 'https'):
            return False
        
        return True
    
    def _normalize_url(self, url: str, base_url: str) -> str:
        """Normalize and resolve URL."""
        try:
            absolute_url = urljoin(base_url, url)
            parsed = urlparse(absolute_url)
            
            # Remove fragment
            cleaned = parsed._replace(fragment='')
            
            # Normalize scheme and domain to lowercase
            cleaned = cleaned._replace(scheme=cleaned.scheme.lower())
            cleaned = cleaned._replace(netloc=cleaned.netloc.lower())
            
            return cleaned.geturl()
        except Exception:
            return None
    
    def _get_user_agent(self) -> str:
        """Get a random User-Agent string."""
        if self.ua:
            try:
                return self.ua.random
            except:
                pass
        return 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
    
    def _get_proxy(self) -> Optional[str]:
        """Get next proxy from rotation."""
        if not self.config.use_proxies or not self.config.proxy_list:
            return None
        
        proxy = self.config.proxy_list[self.proxy_index % len(self.config.proxy_list)]
        self.proxy_index += 1
        return proxy
    
    def _should_retry(self, status_code: int) -> bool:
        """Determine if request should be retried based on status code."""
        retryable_codes = {408, 429, 500, 502, 503, 504}
        return status_code in retryable_codes
    
    async def _fetch_page(self, url: str) -> Tuple[int, Optional[str]]:
        """Fetch a single page with error handling and retries."""
        domain = self._get_domain(url)
        proxy = self._get_proxy()
        
        for attempt in range(self.config.retry_attempts):
            try:
                await self.domain_limiter.acquire(domain)
                await self.total_semaphore.acquire()
                
                headers = {'User-Agent': self._get_user_agent()}
                proxy_url = proxy if proxy else None
                
                async with self.session.get(
                    url,
                    headers=headers,
                    proxy=proxy_url,
                    timeout=aiohttp.ClientTimeout(total=self.config.timeout)
                ) as response:
                    status = response.status
                    if status == 200:
                        content = await response.text()
                        return status, content
                    elif self._should_retry(status):
                        if BACKOFF_AVAILABLE:
                            await asyncio.sleep(self.config.retry_delay * (2 ** attempt))
                        else:
                            await asyncio.sleep(self.config.retry_delay)
                        continue
                    else:
                        return status, None
                        
            except asyncio.TimeoutError:
                if attempt < self.config.retry_attempts - 1:
                    await asyncio.sleep(self.config.retry_delay * (2 ** attempt))
                    continue
                return 408, None
            except aiohttp.ClientError as e:
                if attempt < self.config.retry_attempts - 1:
                    await asyncio.sleep(self.config.retry_delay * (2 ** attempt))
                    continue
                return 0, str(e)
            except Exception as e:
                return 0, str(e)
            finally:
                self.domain_limiter.release(domain)
                self.total_semaphore.release()
        
        return 0, None
    
    def _extract_content(self, html_content: str, url: str) -> PageData:
        """Extract structured content from HTML."""
        try:
            tree = html.fromstring(html_content)
            
            # Extract title
            title = tree.xpath('//title/text()')
            title = title[0].strip() if title else "No title"
            
            # Extract paragraphs
            paragraphs = tree.xpath('//p//text()')
            paragraphs = [p.strip() for p in paragraphs if p.strip()]
            
            # Extract links
            links = tree.xpath('//a/@href')
            normalized_links = []
            for link in links:
                normalized = self._normalize_url(link, url)
                if normalized and self._is_valid_url(normalized):
                    normalized_links.append(normalized)
            
            return PageData(
                url=url,
                title=title,
                paragraphs=paragraphs,
                links=normalized_links,
                timestamp=datetime.utcnow().isoformat(),
                depth=0,  # Will be set by caller
                status_code=200
            )
        except Exception as e:
            return PageData(
                url=url,
                title="Error parsing page",
                paragraphs=[],
                links=[],
                timestamp=datetime.utcnow().isoformat(),
                depth=0,
                status_code=0
            )
    
    async def _process_url(self, url: str, depth: int):
        """Process a single URL: fetch, extract, and queue new URLs."""
        if len(self.visited_urls) >= self.config.max_urls:
            return
        
        if depth > self.config.max_depth:
            return
        
        status, content = await self._fetch_page(url)
        
        if status == 200 and content:
            page_data = self._extract_content(content, url)
            page_data.depth = depth
            page_data.status_code = status
            
            # Save to JSONL
            async with aiofiles.open(self.config.output_file, 'a', encoding='utf-8') as f:
                await f.write(json.dumps(asdict(page_data), ensure_ascii=False) + '\n')
            
            # Mark as visited
            self.visited_urls.add(url)
            self._save_visited_url(url)
            
            # Queue new URLs
            for link in page_data.links:
                if link not in self.visited_urls:
                    await self.url_queue.put((link, depth + 1))
            
            self.stats['pages_scraped'] += 1
        else:
            self.stats['errors'] += 1
            self.visited_urls.add(url)  # Mark failed URLs as visited to avoid retrying
            self._save_visited_url(url)
    
    async def _monitor_progress(self):
        """Display real-time progress statistics."""
        while True:
            await asyncio.sleep(5)
            
            if self.stats['start_time']:
                elapsed = time.time() - self.stats['start_time']
                rate = self.stats['pages_scraped'] / elapsed if elapsed > 0 else 0
                
                print(f"\rProgress: {self.stats['pages_scraped']} pages | "
                      f"Errors: {self.stats['errors']} | "
                      f"Rate: {rate:.2f} pages/s | "
                      f"Queue: {self.url_queue.qsize()}", end='', flush=True)
    
    async def run(self):
        """Main crawling loop."""
        # Initialize session
        connector = aiohttp.TCPConnector(limit=self.config.max_concurrent_total)
        timeout = aiohttp.ClientTimeout(total=self.config.timeout)
        self.session = aiohttp.ClientSession(connector=connector, timeout=timeout)
        
        # Clear output file for fresh start
        with open(self.config.output_file, 'w', encoding='utf-8') as f:
            pass  # Create/truncate file
        
        # Seed the queue with start URLs
        for url in self.config.start_urls:
            normalized = self._normalize_url(url, url)
            if normalized and self._is_valid_url(normalized):
                await self.url_queue.put((normalized, 0))
        
        self.stats['start_time'] = time.time()
        
        # Start monitor task
        monitor_task = asyncio.create_task(self._monitor_progress())
        
        # Create worker tasks
        workers = [
            asyncio.create_task(self._worker())
            for _ in range(self.config.max_concurrent_total)
        ]
        
        # Wait for queue to be empty and all workers to finish
        await self.url_queue.join()
        
        # Cancel workers
        for worker in workers:
            worker.cancel()
        
        monitor_task.cancel()
        
        # Close session
        await self.session.close()
        
        elapsed = time.time() - self.stats['start_time']
        rate = self.stats['pages_scraped'] / elapsed if elapsed > 0 else 0
        
        print(f"\n\nCrawling completed!")
        print(f"Total pages scraped: {self.stats['pages_scraped']}")
        print(f"Total errors: {self.stats['errors']}")
        print(f"Total time: {elapsed:.2f} seconds")
        print(f"Average rate: {rate:.2f} pages/s")
        print(f"Data saved to: {self.config.output_file}")
        print(f"Visited URLs saved to: {self.config.visited_file}")
    
    async def _worker(self):
        """Worker that processes URLs from the queue."""
        while True:
            try:
                url, depth = await self.url_queue.get()
                
                if len(self.visited_urls) >= self.config.max_urls:
                    self.url_queue.task_done()
                    continue
                
                if url in self.visited_urls:
                    self.url_queue.task_done()
                    continue
                
                await self._process_url(url, depth)
                self.url_queue.task_done()
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"Worker error: {e}")
                self.url_queue.task_done()


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(description='Massive Async Web Crawler')
    parser.add_argument('urls', nargs='+', help='Starting URLs')
    parser.add_argument('--max-depth', type=int, default=3, help='Maximum crawl depth')
    parser.add_argument('--max-urls', type=int, default=10000, help='Maximum URLs to crawl')
    parser.add_argument('--max-concurrent', type=int, default=100, help='Max concurrent requests total')
    parser.add_argument('--max-per-domain', type=int, default=5, help='Max concurrent requests per domain')
    parser.add_argument('--timeout', type=float, default=30.0, help='Request timeout in seconds')
    parser.add_argument('--retry-attempts', type=int, default=3, help='Number of retry attempts')
    parser.add_argument('--output', default='scraped_data.jsonl', help='Output JSONL file')
    parser.add_argument('--visited', default='visited.txt', help='Visited URLs file')
    parser.add_argument('--no-uvloop', action='store_true', help='Disable uvloop even if available')
    parser.add_argument('--use-curl-cffi', action='store_true', help='Use curl_cffi for TLS fingerprinting')
    parser.add_argument('--proxies', nargs='+', help='List of proxy URLs')
    parser.add_argument('--allowed-domains', nargs='+', help='Allowed domains (whitelist)')
    
    args = parser.parse_args()
    
    # Default excluded extensions
    excluded_extensions = ['.pdf', '.jpg', '.jpeg', '.png', '.gif', '.zip', '.tar', '.gz', 
                          '.mp3', '.mp4', '.avi', '.mov', '.exe', '.dmg', '.iso']
    
    config = CrawlConfig(
        start_urls=args.urls,
        max_depth=args.max_depth,
        max_urls=args.max_urls,
        max_concurrent_per_domain=args.max_per_domain,
        max_concurrent_total=args.max_concurrent,
        timeout=args.timeout,
        retry_attempts=args.retry_attempts,
        use_proxies=args.proxies is not None,
        proxy_list=args.proxies or [],
        use_uvloop=not args.no_uvloop and UVLOOP_AVAILABLE,
        use_curl_cffi=args.use_curl_cffi,
        output_file=args.output,
        visited_file=args.visited,
        excluded_extensions=excluded_extensions,
        allowed_domains=args.allowed_domains
    )
    
    # Use uvloop if available and enabled
    if config.use_uvloop:
        print("Using uvloop for enhanced performance")
        uvloop.install()
    
    # Create and run crawler
    crawler = MassiveCrawler(config)
    
    try:
        asyncio.run(crawler.run())
    except KeyboardInterrupt:
        print("\nCrawling interrupted by user")
        sys.exit(0)


if __name__ == '__main__':
    main()
