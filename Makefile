SCENARIOS := delay-a delay-b blackhole partition linkdown

.PHONY: up up-tcp down logs inspect $(addprefix scenario-,$(SCENARIOS))

up:
	docker compose up -d --build --force-recreate

# Plain-TCP baseline: same topology, MPTCP not requested.
up-tcp:
	MPTCP=false docker compose up -d --build --force-recreate

down:
	docker compose down

logs:
	docker compose logs -f

inspect:
	scripts/inspect.sh $(or $(PEER),peer1)

$(addprefix scenario-,$(SCENARIOS)): scenario-%:
	scripts/scenario.sh $*
