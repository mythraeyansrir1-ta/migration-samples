.PHONY: test zip
test:
	PYTHONPATH=src python3 -m pytest -q tests
zip:
	cd src && zip -qr ../synthmart.zip .
