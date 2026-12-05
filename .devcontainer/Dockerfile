FROM mcr.microsoft.com/devcontainers/python:1-3.11-bookworm
USER root
# FinTel does not use Yarn; remove the unused source before feature installation.
RUN rm -f /etc/apt/sources.list.d/yarn.list
