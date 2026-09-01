EMULATOR_BIN ?= ../../bigquery-emulator
PROJECT      ?= test
DATASET      ?= hive
HTTP_PORT    ?= 9050
GRPC_PORT    ?= 9060
GCS_HOST     ?= http://localhost:4443

.PHONY: setup
setup: gcs/up emulator/build

.PHONY: gcs/up
gcs/up:
	docker compose up -d fake-gcs

.PHONY: gcs/down
gcs/down:
	docker compose down

# Builds ../../bigquery-emulator from the working tree.
.PHONY: emulator/build
emulator/build:
	$(MAKE) -C ../.. emulator/build

# Runs in the foreground; stop with Ctrl-C.
.PHONY: emulator/run
emulator/run:
	STORAGE_EMULATOR_HOST=$(GCS_HOST) $(EMULATOR_BIN) \
		--project=$(PROJECT) \
		--dataset=$(DATASET) \
		--port=$(HTTP_PORT) \
		--grpc-port=$(GRPC_PORT) \
		--log-level=info

.PHONY: run
run:
	STORAGE_EMULATOR_HOST=$(GCS_HOST) \
	BIGQUERY_EMULATOR_HOST=http://localhost:$(HTTP_PORT) \
	BIGQUERY_PROJECT=$(PROJECT) \
	BIGQUERY_DATASET=$(DATASET) \
	python3 example.py
