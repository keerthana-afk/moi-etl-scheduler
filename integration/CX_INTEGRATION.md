

\# CX ETL Scheduler - Integration and Installation Guide



\## 1. Prerequisites



\- Existing CX application

\- Node.js 22

\- npm

\- Git

\- PostgreSQL or SQL Server metadata database

\- Redis 7 or compatible Redis service

\- Docker Engine / Docker Desktop for Docker runtimes

\- Python for approved native Python runtimes



\## 2. Clone the ETL Repository



&#x20;   git clone https://github.com/keerthana-afk/moi-etl-scheduler.git



\## 3. Integrate Source Code



Merge the client and server ETL directories into the

corresponding directories of the existing CX application.



Preserve existing CX functionality.



Review shared-cx-files.txt for shared integration points,

including:



\- Frontend routes

\- Sidebar navigation

\- Constants and permissions

\- GraphQL schema registration

\- GraphQL resolver registration

\- Database model registration

\- Backend startup and worker initialization

\- File and execution agent HTTP endpoints



Apply only the required ETL changes to these shared files.



\## 4. Install Dependencies



Review npm-dependencies.json and merge the required

dependencies into the existing CX package.json files.



Install dependencies and update the package lock files.



&#x20;   cd client

&#x20;   npm install



&#x20;   cd ../server

&#x20;   npm install



The dependency inventory is a starting point. Verify dynamic

and indirect dependencies as part of integration testing.



\## 5. Database Configuration



Configure the CX metadata database through the existing

environment configuration.



Apply all included ETL migrations in chronological order

using the CX migration launcher.



Back up the metadata database before running migrations.



\## 6. Redis Configuration



Reuse the existing Redis service if available.



Alternatively, start the development Redis container from

the ETL repository:



&#x20;   docker compose -f integration/docker-compose.redis.yml up -d



Verify Redis:



&#x20;   docker compose -f integration/docker-compose.redis.yml exec redis redis-cli ping



Expected response: PONG



Configure the CX ETL backend to use the Redis endpoint.

The sample Compose configuration exposes localhost port 6381.



\## 7. Environment Configuration



Refer to environment-variables.txt for the environment

variable inventory.



Review server/src/etl/config.ts for supported settings.



Configure the required encryption keys, queue settings,

native runtime approvals and storage paths locally.



Do not commit the actual environment file.



\## 8. Docker Runtime Setup



Start Docker Engine or Docker Desktop.



Verify:



&#x20;   docker version

&#x20;   docker info



CX prepares and manages ETL runtime images automatically

after runtime configuration in the application.



\## 9. Start CX Services



Use the existing CX frontend and backend startup commands.



Verify that the ETL worker is running, either embedded in

the backend or through the configured worker launcher.



\## 10. Functional Verification



\- Verify the ETL Scheduler sidebar.

\- Check Overview health indicators.

\- Create a test project.

\- Test database connectivity.

\- Prepare a runtime environment.

\- Validate and publish an ETL script.

\- Execute a manual job.

\- Create an automatic schedule.

\- Verify execution logs and target database records.



\## 11. Production Readiness



Verify TLS, access permissions, backups, recovery,

database compatibility and performance before deployment.



The extracted module must pass an integration smoke test

inside the team's CX environment before production use.



