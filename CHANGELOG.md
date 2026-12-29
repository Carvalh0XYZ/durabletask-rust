# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

## 0.1.2

- Omit empty per-call cookie headers and preserve the scheduler route on managed reads.

## 0.1.1

- Use the package name `durabletask-rust` on crates.io. Rust imports still use `durabletask`.
- Fix a Windows error when the file store flushes a verified payload that already exists.
- Fix the link to the block transport in the API documentation.

## 0.1.0

- First version of the client, the worker, the replay engine and the in-process host.
