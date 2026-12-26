# Your project's image: the released pqflow binary with your models and config.
# Pin the pqflow version; upgrade it on purpose, in its own pull request.
FROM ghcr.io/nandanthakur/pqflow:v0.2.0

# A folder of its own: the base image carries pqflow's sample project in
# /project, whose models and tests must not mix with yours.
USER root
WORKDIR /pipeline
RUN chown pqflow:pqflow /pipeline
COPY --chown=pqflow:pqflow pqflow.toml ./
COPY --chown=pqflow:pqflow models ./models
COPY --chown=pqflow:pqflow data_tests ./data_tests
USER pqflow

# The base image's entrypoint runs pqflow. The scheduler overrides the command
# to `sh -c "pqflow run && pqflow test"` (see deploy/ in the pqflow repository).
CMD ["run"]
