# Snowplow Bigquery Loader

[![Build Status][build-image]][build]
[![Release][release-image]][releases]
[![License][license-image]][license]

This project contains applications required to load Snowplow data into Bigquery with low latency.

Check out [the example config files](./config) for how to configure your loader.

- [Technical Docs][techdocs]
- [Setup Guide][setup]

## Copyright and License

Copyright (c) 2012-present Snowplow Analytics Ltd. All rights reserved.

Licensed under the [Snowplow Limited Use License Agreement][license]. _(If you are uncertain how it applies to your use case, check our answers to [frequently asked questions][faq].)_

[setup]: https://docs.snowplow.io/docs/getting-started-on-snowplow-open-source/
[techdocs]: https://docs.snowplow.io/docs/pipeline-components-and-applications/loaders-storage-targets/bigquery-loader/

[build-image]: https://github.com/snowplow-incubator/snowplow-bigquery-loader/workflows/CI/badge.svg
[build]: https://github.com/snowplow-incubator/snowplow-bigquery-loader/actions/workflows/ci.yml

[release-image]: https://img.shields.io/docker/v/snowplow/bigquery-loader-pubsub?sort=semver&label=release&color=blue
[releases]: https://github.com/snowplow/snowplow-bigquery-loader/releases

[license]: https://docs.snowplow.io/limited-use-license-1.1
[license-image]: https://img.shields.io/badge/license-Snowplow--Limited--Use-blue.svg?style=flat

[faq]: https://docs.snowplow.io/docs/contributing/limited-use-license-faq/
