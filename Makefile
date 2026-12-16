.PHONY: backup-create backup-verify test

test:
	docker build -t telegram-adapter-gs87-tests:local -f tests/Dockerfile .
	docker run --rm -v "$(CURDIR)/tests:/app/tests:ro" telegram-adapter-gs87-tests:local

backup-create:
	$(if $(strip $(FILE)),,$(error FILE is required))
	docker compose exec -T telegram-adapter python -m app.backup create "$(FILE)" $(if $(filter 1,$(OVERWRITE)),--overwrite,)

backup-verify:
	$(if $(strip $(FILE)),,$(error FILE is required))
	docker compose exec -T telegram-adapter python -m app.backup verify "$(FILE)"
