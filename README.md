

\# CX ETL Scheduler



\## Overview



A custom ETL Scheduler module developed for the CX application to

automate data extraction, transformation, loading and scheduling.



\## Features



\- Project-based ETL management

\- Python, Node.js and SQL script execution

\- Docker and native runtime environments

\- Multiple database connections

\- Local and object storage integration

\- CSV and Excel file processing

\- Scheduled file processing and file archiving

\- Manual, interval, daily and cron scheduling

\- Visual ETL workflow builder

\- Incremental loading and upsert

\- Execution history, logging and retries

\- Remote Windows and Linux execution agents



\## Technology Stack



\- Frontend: React and TypeScript

\- Backend: Node.js and TypeScript

\- API: GraphQL

\- Scheduling: Redis and BullMQ

\- Execution: Docker and native interpreters

\- Metadata: CX database

\- Storage: Local filesystem and supported object storage



\## Repository Structure



&#x20;   client/         ETL frontend and GraphQL queries

&#x20;   server/         ETL backend, migrations and tests

&#x20;   integration/    Shared CX integration requirements

&#x20;   docs/           Implementation and operations documentation



\## Installation



Refer to integration/CX\_INTEGRATION.md for setup instructions.



\## Validation



Five functional POCs have been completed in the original CX

development environment:



1\. PostgreSQL to SQL Server

2\. CSV file processing

3\. Visual database transformations

4\. Multi-database integrations

5\. On-premises execution agents



MOI CustomerJourney five-minute scheduling has also been

functionally tested using Node.js and SQL Server.



Production acceptance and live AACC Cache connectivity remain

pending. The extracted module requires integration with the

existing CX application and is not a standalone application.



\## Development



Create a feature branch for changes and submit a pull request

for review before merging into main.



\## Security



Do not commit database passwords, environment credentials,

agent tokens, customer data or production configuration.



