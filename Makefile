MODULES := contracts scanner processor registry history balances
GOLANGCI ?= golangci-lint

define for_each_module
	@for module in $(MODULES); do \
		if [ -n "$$(find $$module -name '*.go' -print -quit)" ]; then \
			echo "==> $$module"; \
			(cd $$module && $(1)) || exit 1; \
		fi; \
	done
endef

.PHONY: check test vet lint fmt tidy

## check: run everything required before a change is done
check: vet lint test

test:
	$(call for_each_module,go test -race -count=1 ./...)

vet:
	$(call for_each_module,go vet ./...)

lint:
	$(call for_each_module,$(GOLANGCI) run ./...)

fmt:
	$(call for_each_module,$(GOLANGCI) fmt ./...)

tidy:
	@for module in $(MODULES); do (cd $$module && go mod tidy) || exit 1; done
