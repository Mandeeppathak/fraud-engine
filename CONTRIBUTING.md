# Contributing

Thank you for considering a contribution to Fraud Engine.

## Development setup

1. Install JDK 17, Maven, Docker, and Docker Compose.
2. Copy `.env.example` to `.env` and replace local development values.
3. Start infrastructure with `docker compose up -d`.
4. Run the application with `mvn spring-boot:run`.
5. Run the test suite with `mvn test`.

## Making a change

- Create a focused branch from `main`.
- Add or update tests for behavioral changes.
- Run `mvn test` and `git diff --check` before opening a pull request.
- Do not commit secrets, API keys, passwords, or generated database files.
- Use the issue templates to report bugs or propose features.

## Pull requests

Describe the problem, implementation, validation performed, and any operational
impact. Keep each pull request focused on one meaningful improvement.
