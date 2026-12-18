# Build stage
FROM public.ecr.aws/lambda/python:3.12 AS builder

# Update packages and install build dependencies needed for wheel compilation
RUN dnf upgrade --refresh -y && \
    dnf install -y gcc git && \
    dnf clean all && \
    rm -rf /var/cache/dnf

RUN pip install --no-cache-dir --upgrade pip

COPY requirements*.txt /tmp/
RUN pip install --no-cache-dir --upgrade --force-reinstall -r /tmp/requirements.txt --target "${LAMBDA_TASK_ROOT}"


# Lambda Runtime image
FROM public.ecr.aws/lambda/python:3.12

RUN dnf upgrade --refresh -y && \
    dnf install -y libxml2 && \
    dnf clean all && \
    rm -rf /var/cache/dnf

# Copy Python packages from builder
COPY --from=builder ${LAMBDA_TASK_ROOT} ${LAMBDA_TASK_ROOT}
ADD mdx ${LAMBDA_TASK_ROOT}

CMD [ "mdx_cumulus.handler" ]