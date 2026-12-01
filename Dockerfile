# The one image every step of the graph runs from; `main.deploy` builds it from the staged files.
# The defaults are the root Makefile's `CLOUD_DEPLOY_REGION` and `RUNTIME_STACK`, and the runtime
# of `.python-version`, as `src/helpers/Dockerfile.template` is rendered for today's jobs.
ARG REGION=us-central1
ARG STACK=google-24-full
ARG PYTHON_VERSION=python314
FROM ${REGION}-docker.pkg.dev/serverless-runtimes/${STACK}/runtimes/${PYTHON_VERSION}

RUN whoami || echo "whoami not found"

USER root
RUN apt-get update && apt-get install -y git openssh-client
USER www-data

COPY . /app

WORKDIR /app

RUN pip3 install --no-cache-dir -r requirements.txt

CMD ["python3", "-m", "main.worker"]
