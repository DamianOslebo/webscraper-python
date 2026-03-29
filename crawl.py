from bs4 import BeautifulSoup
import requests
from urllib import parse
import aiohttp
import asyncio

def normalize_url(url):
    url = url.replace("https://", "")
    url = url.replace("http://", "")
    return url.rstrip("/")

def get_heading_from_html(html):
    soup = BeautifulSoup(html, "html.parser")
    heading = soup.find("h1")
    if heading:
        return heading.text.strip()
    heading = soup.find("h2")
    if heading:
        return heading.text.strip()
    return ""

def get_first_paragraph_from_html(html):
    soup = BeautifulSoup(html, "html.parser")
    main = soup.find("main")
    if main:
        paragraph = main.find("p")
        if paragraph:
            return paragraph.text.strip()
    paragraph = soup.find("p")
    if paragraph:
        return paragraph.text.strip()
    return ""

def get_urls_from_html(html, base_url):
    soup = BeautifulSoup(html, "html.parser")
    urls = []
    for a in soup.find_all("a", href=True):
        href = a["href"]
        full_url = parse.urljoin(base_url, href)
        urls.append(full_url)
    return urls

def get_images_from_html(html, base_url):
    soup = BeautifulSoup(html, "html.parser")
    images = []
    for img in soup.find_all("img", src=True):
        src = img["src"]
        full_url = parse.urljoin(base_url, src)
        images.append(full_url)
    return images

def extract_page_data(html, url):
    return {
        "url": url,
        "heading": get_heading_from_html(html),
        "first_paragraph": get_first_paragraph_from_html(html),
        "outgoing_links": get_urls_from_html(html, url),
        "image_urls": get_images_from_html(html, url)
    }

class AsyncCrawler:
    def __init__(self, base_url, max_concurrency = 5, max_pages = 100):
        self.base_url = base_url
        self.base_domain = parse.urlparse(base_url).hostname
        self.page_data = {}
        self.lock = asyncio.Lock()
        self.max_concurrency = max_concurrency
        self.max_pages = max_pages
        self.semaphore = asyncio.Semaphore(self.max_concurrency)
        self.session = None
        self.should_stop = False
        self.all_tasks = set()

    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.session.close()

    async def addPageVisited(self, normalized_url):
        if self.should_stop:
            return False
        async with self.lock:
            count = sum(1 for v in self.page_data.values() if v is not None)
            if count >= self.max_pages:
                self.should_stop = True
                print("Reached maximum page limit, stopping crawl.")
                for task in self.all_tasks:
                    task.cancel()
                return False
            if normalized_url in self.page_data:
                return False
            self.page_data[normalized_url] = None
            return True
        
    async def get_html(self, url):
        try:
            async with self.session.get(url, headers={"User-Agent": "BootCrawler/1.0"}) as response:
                if response.status != 200:
                    raise aiohttp.ClientError(f"Status code: {response.status}")
                content_type = response.headers.get("Content-Type", "")
                if "text/html" not in content_type:
                    raise aiohttp.ClientError(f"Content-Type is not text/html")
                return await response.text()
        except aiohttp.ClientError as e:
            print(f"Error fetching {url}: {e}")
            return ""

    async def crawl_site_async(base_url, max_concurrency=5, max_pages=100):
        async with AsyncCrawler(base_url, max_concurrency, max_pages) as crawler:
            return await crawler.crawl()

    async def crawl(self):
        await self.crawl_page(self.base_url)
        return self.page_data   

    async def crawl_page(self, current_url=None):
        if self.should_stop:
            return
        if current_url is None:
            current_url = self.base_url
        normalized_current_url = normalize_url(current_url)
        
        parsed_current = parse.urlparse(current_url) if current_url else None
        if self.base_domain != parsed_current.hostname if parsed_current else None:
            return
        
        if not await self.addPageVisited(normalized_current_url):
            return
        
        html = None
        async with self.semaphore:
            #print(f"Crawling: {current_url}") 
            html = await self.get_html(current_url)
        
        if html:
            page_data = extract_page_data(html, current_url)
            async with self.lock:
                self.page_data[normalized_current_url] = page_data
            tasks = []
            try:
                for link in page_data["outgoing_links"]:
                    task = asyncio.create_task(self.crawl_page(link))
                    self.all_tasks.add(task)
                    tasks.append(task)
                await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                for task in tasks:
                    self.all_tasks.discard(task)
