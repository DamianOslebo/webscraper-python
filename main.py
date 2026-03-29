import sys
from crawl import AsyncCrawler
from json_report import write_json_report
import asyncio

def main():
    if len(sys.argv) < 4:
        print("no website provided")
        sys.exit(1)
    elif len(sys.argv) > 4:
        print("too many arguments provided")
        sys.exit(1)
    else:
        website = sys.argv[1]
        max_concurrency = int(sys.argv[2])
        max_pages = int(sys.argv[3])
        print(f"starting crawl: {website}")
        results = asyncio.run(AsyncCrawler.crawl_site_async(website, max_concurrency, max_pages))

        '''
        for url, data in results.items():
            if data is None:
                continue
            print(f"URL: {url}")
            print(f"Heading: {data['heading']}")
            print(f"First Paragraph: {data['first_paragraph']}")
            print(f"Outgoing Links: {data['outgoing_links']}")
            print(f"Image URLs: {data['image_urls']}")
        else:
            print("failed to fetch the website")
        '''
        print(f"crawled {len(results)} pages, writing report...")
        write_json_report(results)

if __name__ == "__main__":
    main()
