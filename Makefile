PYTHON := .venv/bin/python
PIP := .venv/bin/pip
URL ?= https://example.com
SITEMAP ?= https://example.com/sitemap.xml
MAX_PAGES ?= 50
MAX_DEPTH ?= 2
MAX_CONCURRENT ?= 10
RATE ?= 2.0
CONFIG ?= config.yaml
OUTPUT ?= output/crawler.db
REPORT ?= output/report.html

.DEFAULT_GOAL := help

.PHONY: help install test clean demo run report crawl fast polite sitemap

help:
	@printf "Setup & Checks:\n"
	@printf "  make install                                   Create .venv and install dependencies\n"
	@printf "  make test                                      Run full unittest suite\n"
	@printf "  make clean                                     Remove files in output/\n\n"
	@printf "Level 1 - Quick Start:\n"
	@printf "  make demo                                      Run demo preset and open HTML report\n"
	@printf "  make run                                       Run using config.yaml\n"
	@printf "  make report                                    Open last output/report.html\n\n"
	@printf "Level 2 - Presets & Parameters:\n"
	@printf "  make crawl URL=...                             Crawl URL with default report\n"
	@printf "  make fast URL=... MAX_PAGES=100                High-concurrency JSON crawl\n"
	@printf "  make polite URL=... MAX_PAGES=50               Polite robots.txt + SQLite crawl\n\n"
	@printf "Level 3 - Advanced:\n"
	@printf "  make sitemap SITEMAP=... MAX_PAGES=50 RATE=2.0 Sitemap crawl with rate limit & logs\n"

install:
	python3 -m venv .venv
	$(PIP) install -r requirements.txt

test:
	$(PYTHON) -m unittest discover -s tests -v

clean:
	rm -rf output/*

demo:
	$(PYTHON) crawler.py --preset demo --open

run:
	$(PYTHON) crawler.py --config "$(CONFIG)"

report:
	xdg-open "$(REPORT)"

crawl:
	$(PYTHON) crawler.py '$(URL)' --max-pages $(MAX_PAGES) --max-depth $(MAX_DEPTH) --open

fast:
	$(PYTHON) crawler.py '$(URL)' --preset fast --max-pages $(MAX_PAGES) --max-depth $(MAX_DEPTH) --open

polite:
	$(PYTHON) crawler.py '$(URL)' --preset polite --max-pages $(MAX_PAGES) --max-depth $(MAX_DEPTH) --open

sitemap:
	$(PYTHON) crawler.py --sitemap '$(SITEMAP)' --max-pages $(MAX_PAGES) --max-depth $(MAX_DEPTH) --max-concurrent $(MAX_CONCURRENT) --rate-limit $(RATE) --respect-robots --output "$(OUTPUT)" --log-file output/crawler.log --stats-json output/stats.json --html-report "$(REPORT)" --open
