.PHONY: generate-crd check-crd

generate-crd:
	cargo run --quiet --bin crdgen > manifests/databaseautoscaler-crd.yaml

check-crd:
	@tmp_file=$$(mktemp); \
	cargo run --quiet --bin crdgen > $$tmp_file; \
	diff -u manifests/databaseautoscaler-crd.yaml $$tmp_file; \
	rm -f $$tmp_file
