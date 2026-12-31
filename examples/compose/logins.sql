-- One login per component. The passwords are for this example only.
CREATE ROLE migrator LOGIN CREATEROLE PASSWORD 'migrator';
CREATE ROLE shop LOGIN PASSWORD 'shop';
CREATE ROLE worker LOGIN PASSWORD 'worker';
CREATE ROLE collector LOGIN PASSWORD 'collector';
CREATE ROLE purger LOGIN PASSWORD 'purger';
CREATE DATABASE shop OWNER migrator;
