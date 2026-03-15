.PHONY: infra-up infra-down build-services run-gateway run-processor run-rules

infra-up:
	docker compose -f infra/docker-compose.yml up -d

infra-down:
	docker compose -f infra/docker-compose.yml down

build-services:
	cd gateway-springboot && mvn -DskipTests package
	cd processor-springboot && mvn -DskipTests package

run-gateway:
	cd gateway-springboot && mvn spring-boot:run

run-processor:
	cd processor-springboot && mvn spring-boot:run

run-rules:
	cd rules-flask && python app.py
