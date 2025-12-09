# metabase/Dockerfile
FROM metabase/metabase:latest

# Create plugins directory (Metabase loads them automatically)
USER root
RUN mkdir -p /plugins
RUN chown -R metabase /plugins

# Switch to Metabase user
USER metabase

# Expose Metabase port
EXPOSE 3000

CMD ["java","-jar","/app/metabase.jar"]
