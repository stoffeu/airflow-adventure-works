FROM mcr.microsoft.com/mssql/server:2022-latest

USER root
RUN mkdir -p /opt/adventureworks && chown mssql /opt/adventureworks
ADD --chown=mssql:root \
    https://github.com/Microsoft/sql-server-samples/releases/download/adventureworks/AdventureWorks2016.bak \
    /opt/adventureworks/AdventureWorks2016.bak
COPY --chown=mssql:root --chmod=755 entrypoint.sh /opt/adventureworks/entrypoint.sh

USER mssql
ENTRYPOINT ["/opt/adventureworks/entrypoint.sh"]
