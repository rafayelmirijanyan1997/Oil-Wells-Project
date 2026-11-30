# Oil Wells Project

Course project for USC DSCI 560 (Data Science Professional Practicum).

It turns scanned oil-well files (PDFs) into a searchable SQLite table and adds live well data from the web:

1. `extractor.py` reads each well PDF with `pypdf`, falls back to OCR (Tesseract) for scanned pages, and pulls out fields such as the well's API number, latitude and longitude (converted from degrees, minutes, seconds) and stimulation records.
2. `db_migrate_add_drillingedge_cols.py` adds columns for status, well type, closest city and latest oil and gas production.
3. `drillingedge_enrich.py` looks each well up on DrillingEdge by its API number with Selenium and fills in those columns.
4. `debug_one_pdf.py` OCRs one PDF in batches, which helps when tuning the extractor.

`data/` holds the source well PDFs and `ocr_full_dump/` the OCR text of each page.

## Run

```bash
pip install pypdf pdf2image pytesseract selenium
python extractor.py
python db_migrate_add_drillingedge_cols.py
python drillingedge_enrich.py
```

OCR needs Tesseract and Poppler installed on the system.
