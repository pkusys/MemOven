# Notices and attribution

## Trace data

The replay files contain adaptations of public datasets released under [Creative Commons Attribution 4.0 International](https://creativecommons.org/licenses/by/4.0/). Changes include function and request selection, owner grouping, identifier replacement, time reconstruction, unit conversion, memory and duration assignment, and the addition of executable workloads. [Workload construction](WORKLOAD.md) describes these transformations. Keep the credits and license link with the data. No endorsement is implied.

- Microsoft, [Azure Functions 2019](https://github.com/Azure/AzurePublicDataset/blob/master/AzureFunctionsDataset2019.md), [dataset license](https://github.com/Azure/AzurePublicDataset/blob/master/LICENSE). Mohammad Shahrad, Rodrigo Fonseca, Inigo Goiri, Gohar Chaudhry, Paul Batum, Jason Cooke, Eduardo Laureano, Colby Tresness, Mark Russinovich and Ricardo Bianchini. [Serverless in the Wild](https://www.usenix.org/conference/atc20/presentation/shahrad), USENIX ATC 2020.
- Huawei Research UK, Systems Infrastructure Research lab and the Huawei YuanRong team. [Huawei Private 2023](https://github.com/sir-lab/data-release/blob/main/README_data_release_2023.md). [How Does It Function? Characterizing Long-term Trends in Production Serverless Workloads](https://doi.org/10.1145/3620678.3624783), SoCC 2023.
- Huawei Research UK, Systems Infrastructure Research lab and the Huawei YuanRong team. [Huawei Public 2025](https://github.com/sir-lab/data-release/blob/main/README_data_release_2025.md). [Serverless Cold Starts and Where to Find Them](https://doi.org/10.1145/3689031.3696073), EuroSys 2025. See the [Huawei release and license statement](https://github.com/sir-lab/data-release#readme).

## Software

Software rights remain with the respective rights holders. This notice grants no additional software rights. The data license applies to the trace data.

The build retrieves [Go](https://go.dev/LICENSE) 1.27.5, [containerd](https://github.com/containerd/containerd) 2.4.3 and its shim, [runc](https://github.com/opencontainers/runc) 1.6.0 and [RootlessKit](https://github.com/rootless-containers/rootlesskit) 2.3.6. See the [download locations](config/sources).

The broker uses [Apache Kafka](https://kafka.apache.org/) 3.9.1. The Python client uses [confluent-kafka](https://github.com/confluentinc/confluent-kafka-python) 2.10.1 and its bundled [librdkafka](https://github.com/confluentinc/librdkafka). See the [dependency lock](src/kafka.lock.json). The guest links [OpenSSL](https://openssl-library.org/source/license/) and [zlib](https://zlib.net/zlib_license.html). Third-party downloads, compiled binaries, Python and Java runtimes are installed separately. Consult the licenses and notices of each component before redistributing builds.
