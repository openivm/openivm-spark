# syntax=docker/dockerfile:1.7

ARG NODE_VERSION

FROM ubuntu:22.04@sha256:f64b2ffc2f10ab8f8505aa56b2664bd846cbb9df87c7e2532e30f7667021c0e6 AS openivm-builder

ARG DUCKDB_CLI_SHA256
ARG DUCKDB_CLI_VERSION
ARG DUCKDB_COMMIT
ARG DUCKDB_REF
ARG EXTENSION_CI_TOOLS_COMMIT
ARG LPTS_BRANCH
ARG LPTS_COMMIT
ARG LPTS_REPO
ARG NATIVE_BUILD_JOBS
ARG OPENIVM_BRANCH
ARG OPENIVM_COMMIT
ARG OPENIVM_REPO
ARG LPTS_DUCKLAKE_COMMIT
ARG UBUNTU_MIRROR
ARG VCPKG_COMMIT
ARG VCPKG_REPO

ENV DEBIAN_FRONTEND=noninteractive

RUN if [ "${UBUNTU_MIRROR}" != "http://archive.ubuntu.com/ubuntu" ]; then \
      sed -i \
        "s|http://archive.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g" \
        /etc/apt/sources.list; \
    fi \
    && apt-get update -o Acquire::ForceIPv4=true -o Acquire::Retries=3 -o Acquire::http::Timeout=60 \
    && apt-get install -y --no-install-recommends ca-certificates curl gnupg \
    && curl -fsSL 'https://keyserver.ubuntu.com/pks/lookup?op=get&search=0xC8EC952E2A0E1FBDC5090F6A2C277A0A352154E5' -o /tmp/toolchain-key \
    && test "$(gpg --show-keys --with-colons /tmp/toolchain-key | awk -F: '$1 == "fpr" { print $10; exit }')" = C8EC952E2A0E1FBDC5090F6A2C277A0A352154E5 \
    && gpg --dearmor -o /usr/share/keyrings/ubuntu-toolchain.gpg /tmp/toolchain-key \
    && rm /tmp/toolchain-key \
    && echo 'deb [signed-by=/usr/share/keyrings/ubuntu-toolchain.gpg] https://ppa.launchpadcontent.net/ubuntu-toolchain-r/test/ubuntu jammy main' > /etc/apt/sources.list.d/ubuntu-toolchain.list \
    && apt-get update -o Acquire::ForceIPv4=true -o Acquire::Retries=3 -o Acquire::http::Timeout=60 \
    && apt-get install -y --no-install-recommends \
      build-essential \
      ca-certificates \
      gcc-13 \
      g++-13 \
      cmake \
      curl \
      git \
      libssl-dev \
      ninja-build \
      pkg-config \
      python3 \
      python3-pip \
      unzip \
      zip \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

RUN --mount=type=cache,target=/root/.gitcache \
    git clone --branch "${OPENIVM_BRANCH}" --depth 50 "${OPENIVM_REPO}" . \
    && git fetch --depth 1 origin "${OPENIVM_COMMIT}" \
    && git checkout --detach "${OPENIVM_COMMIT}" \
    && test "$(git rev-parse HEAD)" = "${OPENIVM_COMMIT}" \
    && git config --global url."https://github.com/".insteadOf "git@github.com:" \
    && git config -f .gitmodules submodule.third_party/lpts.url "${LPTS_REPO}" \
    && git submodule sync --recursive \
    && git submodule update --init --recursive --depth 1 duckdb extension-ci-tools \
    && git -C duckdb fetch --depth 1 origin tag "${DUCKDB_REF}" \
    && git -C duckdb checkout --detach "${DUCKDB_COMMIT}" \
    && test "$(git -C duckdb rev-parse HEAD)" = "${DUCKDB_COMMIT}" \
    && git -C duckdb submodule update --init --recursive --depth 1 \
    && test "$(git -C extension-ci-tools rev-parse HEAD)" = "${EXTENSION_CI_TOOLS_COMMIT}" \
    && cd third_party/lpts \
    && git init -q \
    && (git remote add origin "${LPTS_REPO}" 2>/dev/null || git remote set-url origin "${LPTS_REPO}") \
    && git fetch --depth 50 origin "${LPTS_BRANCH}" \
    && git checkout --detach "${LPTS_COMMIT}" \
    && test "$(git rev-parse HEAD)" = "${LPTS_COMMIT}" \
    && git submodule update --init --recursive --depth 1 \
    && test "$(git -C third_party/ducklake rev-parse HEAD)" = "${LPTS_DUCKLAKE_COMMIT}" \
    && git clone --filter=blob:none --no-checkout "${VCPKG_REPO}" /opt/vcpkg \
    && git -C /opt/vcpkg fetch --depth 1 origin "${VCPKG_COMMIT}" \
    && git -C /opt/vcpkg checkout --detach "${VCPKG_COMMIT}" \
    && test "$(git -C /opt/vcpkg rev-parse HEAD)" = "${VCPKG_COMMIT}" \
    && /opt/vcpkg/bootstrap-vcpkg.sh -disableMetrics

RUN test "$(gcc-13 -dumpversion | cut -d. -f1)" = 13 \
    && CC=gcc-13 CXX=g++-13 VCPKG_ROOT=/opt/vcpkg \
       VCPKG_TOOLCHAIN_PATH=/opt/vcpkg/scripts/buildsystems/vcpkg.cmake \
       USE_MERGED_VCPKG_MANIFEST=1 CMAKE_BUILD_PARALLEL_LEVEL="${NATIVE_BUILD_JOBS}" \
       GEN=ninja make release

RUN mkdir -p /artifacts /opt/downloads \
    && curl -fsSL \
       "https://github.com/duckdb/duckdb/releases/download/${DUCKDB_CLI_VERSION}/duckdb-cli-linux-amd64.tar.gz" \
       -o /opt/downloads/duckdb-cli-linux-amd64.tar.gz \
    && printf '%s  %s\n' "${DUCKDB_CLI_SHA256}" /opt/downloads/duckdb-cli-linux-amd64.tar.gz \
       | sha256sum -c - \
    && tar -xzf /opt/downloads/duckdb-cli-linux-amd64.tar.gz -C /opt/downloads \
    && install -m 0755 /opt/downloads/duckdb /artifacts/duckdb \
    && cp build/release/extension/openivm/openivm.duckdb_extension /artifacts/ \
    && cd /artifacts \
    && sha256sum openivm.duckdb_extension duckdb > SHA256SUMS \
    && rm -rf /opt/downloads

# Ubuntu 20.04's libgcc_s.so.1 (GCC 10) needs glibc 2.14; later builds need 2.35.
FROM ubuntu:20.04@sha256:8feb4d8ca5354def3d8fce243717141ce31e2c428701f6682bd2fafe15388214 AS native-gcc-runtime

FROM ubuntu:22.04@sha256:f64b2ffc2f10ab8f8505aa56b2664bd846cbb9df87c7e2532e30f7667021c0e6 AS native-runtime-check
ARG DUCKDB_CLI_VERSION
COPY --from=openivm-builder /artifacts/ /artifacts/
COPY --from=native-gcc-runtime /usr/lib/x86_64-linux-gnu/libgcc_s.so.1 /artifacts/libgcc_s.so.1
# Ship the C++ runtime this probe runs on beside the CLI. Spark puts that
# directory first on the CLI's LD_LIBRARY_PATH, so hosts with an older or no
# C++ runtime need no library-path setting. The shipped files need only
# GCC_4.2.0 from libgcc_s.so.1, so Ubuntu 20.04's keeps the glibc floor at 2.34.
RUN glibc_version="$(getconf GNU_LIBC_VERSION | cut -d" " -f2)" \
    && test "${glibc_version}" = 2.35 \
    && grep -aq 'GLIBCXX_3.4.30' /usr/lib/x86_64-linux-gnu/libstdc++.so.6 \
    && cp -L /usr/lib/x86_64-linux-gnu/libstdc++.so.6 /artifacts/ \
    && (cd /artifacts && sha256sum openivm.duckdb_extension duckdb libstdc++.so.6 libgcc_s.so.1 > SHA256SUMS) \
    && test "$(LD_LIBRARY_PATH=/artifacts /artifacts/duckdb --version | awk '{print $1; exit}')" = "${DUCKDB_CLI_VERSION}" \
    && mkdir -p /artifacts/runtime \
    && LD_LIBRARY_PATH=/artifacts /artifacts/duckdb -unsigned -noheader -csv -c "LOAD '/artifacts/openivm.duckdb_extension'; \
       SET openivm_files_path='/artifacts/runtime'; CREATE TABLE openivm_runtime_source(id INTEGER); \
       CREATE OR REPLACE MATERIALIZED VIEW openivm_runtime_probe AS SELECT id FROM openivm_runtime_source; \
       SELECT DISTINCT refresh_type_name FROM openivm_compile_with_facts('openivm_runtime_probe', \
       '{\"target_dialect\":\"spark\",\"compile_only\":true}');" | grep -Fx SIMPLE_PROJECTION

# RHEL 9 pairs the documented glibc floor (2.34) with a libstdc++ too old for
# the extension, like Fabric Runtime 1.3. Delete the host libstdc++ and
# libgcc_s and require the shipped pair to compile on its own.
FROM registry.access.redhat.com/ubi9/ubi-minimal:9.9-1798010985@sha256:66d1fdeeb28ccb47a769750494fddba2b23ddbca7dc3958f67ede3ff1d501b3d AS native-portability-check
COPY --from=native-runtime-check /artifacts/ /artifacts/
RUN test "$(getconf GNU_LIBC_VERSION | cut -d" " -f2)" = 2.34 \
    && ! grep -aq 'GLIBCXX_3.4.30' /usr/lib64/libstdc++.so.6 \
    && rm -f /usr/lib64/libstdc++.so.6* /usr/lib64/libgcc_s* \
    && ! /artifacts/duckdb --version \
    && mkdir -p /tmp/openivm-portability \
    && LD_LIBRARY_PATH=/artifacts /artifacts/duckdb -unsigned -noheader -csv -c "LOAD '/artifacts/openivm.duckdb_extension'; \
       SET openivm_files_path='/tmp/openivm-portability'; CREATE TABLE openivm_runtime_source(id INTEGER); \
       CREATE OR REPLACE MATERIALIZED VIEW openivm_runtime_probe AS SELECT id FROM openivm_runtime_source; \
       SELECT DISTINCT refresh_type_name FROM openivm_compile_with_facts('openivm_runtime_probe', \
       '{\"target_dialect\":\"spark\",\"compile_only\":true}');" | grep -Fx SIMPLE_PROJECTION

FROM eclipse-temurin:17-jdk-noble@sha256:b73c483fd77e77ad71b25cc146de5172bf9cf34339ccd8aad4996e1878280810 AS jdk17

FROM node:${NODE_VERSION}-bookworm-slim@sha256:48abc13a19400ca3985071e287bd405a1d99306770eb81d61202fb6b65cf0b57 AS node-runtime

FROM docker:27.5.1-cli@sha256:851f91d241214e7c6db86513b270d58776379aacc5eb9c4a87e5b47115e3065c AS docker-cli

FROM eclipse-temurin:21-jdk-noble@sha256:1afee26c547e1aa89f47404854dd09203b8bd35a2be269e16bdfd69c4a2c2b50 AS devcontainer

ARG NODE_VERSION
ARG NPM_VERSION
ARG GH_CLI_SHA256
ARG GH_CLI_VERSION
ARG SBT_VERSION
ARG TARGETARCH
ARG UBUNTU_MIRROR

RUN if [ "${TARGETARCH}" != "amd64" ]; then \
      echo "openivm-spark-devcontainer supports only linux/amd64; TARGETARCH=${TARGETARCH:-unset}" >&2; \
      exit 1; \
    fi

ENV DEBIAN_FRONTEND=noninteractive \
    JAVA_HOME=/opt/java/jdk-17 \
    NPM_CONFIG_AUDIT=false \
    NPM_CONFIG_FUND=false \
    NPM_CONFIG_UPDATE_NOTIFIER=false \
    OPENIVM_CLI_PATH=/opt/openivm/duckdb \
    OPENIVM_EXTENSION_PATH=/opt/openivm/openivm.duckdb_extension \
    OPENIVM_JAVA_HOME_SPARK_35=/opt/java/jdk-17 \
    OPENIVM_JAVA_HOME_SPARK_41=/opt/java/jdk-21 \
    OPENIVM_NATIVE_DIR=/opt/openivm \
    OPENIVM_SPARK_TARGET=spark-3.5 \
    PATH=/opt/java/jdk-17/bin:/opt/openivm-node-tooling/node_modules/.bin:${PATH}

LABEL org.opencontainers.image.description="OpenIVM Spark development and CI toolchain" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.source="https://github.com/openivm/openivm-spark" \
      org.opencontainers.image.title="openivm-spark-devcontainer"

RUN if [ "${UBUNTU_MIRROR}" != "http://archive.ubuntu.com/ubuntu" ]; then \
      sed -i \
        "s|http://archive.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g" \
        /etc/apt/sources.list.d/ubuntu.sources; \
    fi \
    && apt-get update -o Acquire::ForceIPv4=true -o Acquire::Retries=3 -o Acquire::http::Timeout=60 \
    && apt-get install -y --no-install-recommends \
      bash \
      build-essential \
      ca-certificates \
      curl \
      git \
      jq \
      less \
      lsof \
      make \
      openssh-client \
      procps \
      python3 \
      python3-pip \
      python3-venv \
      rsync \
      sudo \
      unzip \
      zip \
    && rm -rf /var/lib/apt/lists/*

COPY --from=jdk17 /opt/java/openjdk /opt/java/jdk-17
COPY --from=node-runtime /usr/local/ /usr/local/
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker-cli /usr/local/libexec/docker/cli-plugins/ /usr/local/libexec/docker/cli-plugins/
COPY --from=native-portability-check /artifacts/ /opt/openivm/

COPY spark-ext/dev/requirements-py4j-spark-3.5.txt spark-ext/dev/requirements-py4j-spark-4.1.txt /opt/openivm-python/
RUN set -eu; for target in spark-3.5 spark-4.1; do \
      python3 -m pip install --no-cache-dir --no-deps --only-binary=:all: --require-hashes \
        --target "/opt/openivm-python/${target}" \
        -r "/opt/openivm-python/requirements-py4j-${target}.txt"; \
    done

RUN ln -s /opt/java/openjdk /opt/java/jdk-21 \
    && ln -s /opt/java/jdk-17 /opt/java/openjdk-17 \
    && existing_group="$(getent group 1000 | cut -d: -f1)" \
    && if getent group vscode >/dev/null 2>&1; then \
      test "$(getent group vscode | cut -d: -f3)" = "1000" \
        || { echo "Existing vscode group does not use required GID 1000" >&2; exit 1; }; \
    elif [ -n "${existing_group}" ]; then \
      groupmod --new-name vscode "${existing_group}"; \
    else \
      groupadd --gid 1000 vscode; \
    fi \
    && existing_user="$(getent passwd 1000 | cut -d: -f1)" \
    && if id vscode >/dev/null 2>&1; then \
      test "$(id -u vscode)" = "1000" \
        || { echo "Existing vscode user does not use required UID 1000" >&2; exit 1; }; \
    elif [ -n "${existing_user}" ]; then \
      usermod --login vscode "${existing_user}"; \
    else \
      useradd --uid 1000 --gid vscode --create-home --shell /bin/bash vscode; \
    fi \
    && if [ "$(getent passwd vscode | cut -d: -f6)" != "/home/vscode" ]; then \
      usermod --home /home/vscode --move-home vscode; \
    fi \
    && usermod --gid vscode --shell /bin/bash vscode \
    && printf 'vscode ALL=(root) NOPASSWD:ALL\n' > /etc/sudoers.d/vscode \
    && chmod 0440 /etc/sudoers.d/vscode \
    && mkdir -p /opt/downloads /opt/openivm-node-tooling /opt/sbt \
    && chown -R vscode:vscode /opt/openivm-node-tooling \
    && curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" \
      -o /opt/downloads/sbt.tgz \
    && printf '%s  %s\n' \
      '23543bc4597b552e8e2c27d695fe672ec235ab8a64f766b37828fb68c6d9d910' \
      '/opt/downloads/sbt.tgz' \
      | sha256sum -c - \
    && tar -xzf /opt/downloads/sbt.tgz -C /opt \
    && GH_CLI_ARCHIVE="/opt/downloads/gh_${GH_CLI_VERSION}_linux_${TARGETARCH}.tar.gz" \
    && curl -fsSL \
      "https://github.com/cli/cli/releases/download/v${GH_CLI_VERSION}/gh_${GH_CLI_VERSION}_linux_${TARGETARCH}.tar.gz" \
      -o "${GH_CLI_ARCHIVE}" \
    && printf '%s  %s\n' "${GH_CLI_SHA256}" "${GH_CLI_ARCHIVE}" | sha256sum -c - \
    && tar -xzf "${GH_CLI_ARCHIVE}" -C /opt/downloads \
    && install -m 0755 \
      "/opt/downloads/gh_${GH_CLI_VERSION}_linux_${TARGETARCH}/bin/gh" \
      /usr/local/bin/gh \
    && rm -rf /opt/downloads \
    && ln -s /opt/sbt/bin/sbt /usr/local/bin/sbt \
    && chown -R vscode:vscode /opt/openivm /opt/sbt /home/vscode

WORKDIR /opt/openivm-node-tooling

COPY --chown=vscode:vscode package.json package-lock.json ./

USER vscode

RUN HOME=/home/vscode test "$(node --version)" = "v${NODE_VERSION}" \
    && test "$(npm --version)" = "${NPM_VERSION}" \
    && HOME=/home/vscode npm ci

USER root

RUN for binary in devcontainer nx prettier tsc tsx; do \
      ln -s "/opt/openivm-node-tooling/node_modules/.bin/${binary}" "/usr/local/bin/${binary}"; \
    done

WORKDIR /opt/openivm-sbt

COPY --chown=vscode:vscode spark-ext/.sbtopts ./
COPY --chown=vscode:vscode spark-ext/build.sbt ./
COPY --chown=vscode:vscode spark-ext/project/ ./project/

RUN mkdir -p ivm-common ivm-compiler ivm-executor ivm-extension ivm-it \
    && chown -R vscode:vscode /opt/openivm-sbt

USER vscode

RUN HOME=/home/vscode OPENIVM_SPARK_TARGET=spark-3.5 JAVA_HOME=/opt/java/jdk-17 sbt -batch update \
    && HOME=/home/vscode OPENIVM_SPARK_TARGET=spark-4.1 JAVA_HOME=/opt/java/jdk-21 sbt -batch update

USER root

COPY --chmod=755 spark-ext/dev/docker/entrypoint.sh /usr/local/bin/openivm-entrypoint
COPY --chmod=755 .devcontainer/scripts/post-create.sh /usr/local/share/openivm-spark/post-create.sh

RUN cd /opt/openivm \
    && sha256sum -c SHA256SUMS \
    && /opt/openivm/duckdb --version \
    && /opt/java/jdk-17/bin/java -version \
    && /opt/java/jdk-21/bin/java -version \
    && gh --version \
    && sbt --script-version

ARG MAVEN_VERSION
ARG MAVEN_SHA256
RUN curl -fsSL --retry 3 \
      "https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/${MAVEN_VERSION}/apache-maven-${MAVEN_VERSION}-bin.tar.gz" \
      -o /tmp/maven.tgz \
    && printf '%s  /tmp/maven.tgz\n' "${MAVEN_SHA256}" | sha256sum -c - \
    && tar -xzf /tmp/maven.tgz -C /opt \
    && rm /tmp/maven.tgz \
    && ln -s "/opt/apache-maven-${MAVEN_VERSION}/bin/mvn" /usr/local/bin/mvn \
    && install -d -o vscode -g vscode /opt/specular

COPY --chmod=0755 <<'SH' /usr/local/bin/specular
#!/bin/sh
export JAVA_HOME=/opt/java/jdk-21
export PATH="$JAVA_HOME/bin:$PATH"
exec /opt/specular/bin/specular "$@"
SH

ENV HOME=/home/vscode

USER vscode
WORKDIR /workspaces/openivm-spark

ARG COMMUNITY_MODULES_SHA256
ARG COMMUNITY_MODULES_VERSION
ARG SPECULAR_COMMIT
ARG SPECULAR_SHA256
ARG SPECULAR_VERSION
ARG TLA2TOOLS_SHA256
ARG TLA2TOOLS_VERSION
COPY .devcontainer/requirements-specular.txt /opt/openivm-python/
RUN --mount=type=cache,target=/home/vscode/.m2,uid=1000,gid=1000 <<'SH'
set -eu
work="$(mktemp -d)"
cd "$work"
curl -fsSL --retry 3 "https://codeload.github.com/mdrakiburrahman/Specular/tar.gz/${SPECULAR_COMMIT}" -o specular.tar.gz
printf '%s  specular.tar.gz\n' "$SPECULAR_SHA256" | sha256sum -c -
test "$(gzip -dc specular.tar.gz | git get-tar-commit-id)" = "$SPECULAR_COMMIT"

# Build the wheel and all five tool environments from the same verified wheels.
export PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_CACHE_DIR=1
python3 -m pip download --only-binary=:all: --require-hashes -d wheels -r /opt/openivm-python/requirements-specular.txt
export PIP_NO_INDEX=1 PIP_FIND_LINKS="$work/wheels"
python3 -m venv /opt/specular
/opt/specular/bin/pip install --no-deps ./specular.tar.gz
test "$(specular --version)" = "specular $SPECULAR_VERSION"
# The SDK wheel declares MIT but omits its license file. No agent CLI is installed.
curl -fsSL --retry 3 https://raw.githubusercontent.com/microsoft/copilot-sdk/f13e4a2cc7e4e220974d2333142234e162a3252e/LICENSE \
  -o /opt/specular/github-copilot-sdk.LICENSE
echo '2510b446bc1f0cf9702453075d20cd88631e20e5642658edb7325d9c1eb534f7  /opt/specular/github-copilot-sdk.LICENSE' | sha256sum -c -

# Use the installed bundle's runtime path, not a hard-coded per-install directory key.
runtime="$(python3 -I /opt/specular/lib/python*/site-packages/specular_cli/_runtime/src/specular/layout.py)"
mkdir -p "$runtime/lib"
cd "$runtime/lib"
curl -fsSL --retry 3 "https://github.com/tlaplus/tlaplus/releases/download/${TLA2TOOLS_VERSION}/tla2tools.jar" -o tla2tools.jar
curl -fsSL --retry 3 "https://github.com/tlaplus/CommunityModules/releases/download/${COMMUNITY_MODULES_VERSION}/CommunityModules-deps.jar" -o CommunityModules-deps.jar
printf '%s  tla2tools.jar\n%s  CommunityModules-deps.jar\n' "$TLA2TOOLS_SHA256" "$COMMUNITY_MODULES_SHA256" | sha256sum -c -
specular setup --tools-only
rm -r "$work"
SH

ENTRYPOINT ["/usr/local/bin/openivm-entrypoint"]
CMD ["sleep", "infinity"]
