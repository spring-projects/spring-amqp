Spring AMQP [![Build Status](https://github.com/spring-projects/spring-amqp/actions/workflows/ci-snapshot.yml/badge.svg)](https://github.com/spring-projects/spring-amqp/actions/workflows/ci-snapshot.yml)
[![Revved up by Develocity](https://img.shields.io/badge/Revved%20up%20by-Develocity-06A0CE?logo=Gradle&labelColor=02303A)](https://ge.spring.io/scans?search.rootProjectNames=spring-amqp)
===========

This project provides support for using Spring and Java with [AMQP 0.9.1](https://www.rabbitmq.com/amqp-0-9-1-reference.html), and in particular [RabbitMQ](https://www.rabbitmq.com/).

# Code of Conduct

Please see our [Code of conduct](https://github.com/spring-projects/.github/blob/main/CODE_OF_CONDUCT.md).

# Reporting Security Vulnerabilities

Please see our [Security policy](https://github.com/spring-projects/spring-amqp/security/policy).

# Checking out and Building

To check out the project from [GitHub](https://github.com/SpringSource/spring-amqp) and build from source using [Gradle](https://gradle.org/), do the following:

	git clone git://github.com/SpringSource/spring-amqp.git
	cd spring-amqp
	./gradlew build

If you encounter out of memory errors during the build, increase available heap and permgen for Gradle:

	GRADLE_OPTS='-XX:MaxPermSize=1024m -Xmx1024m'

To build and publish jars to your local Maven repository:

	./gradlew publishToMavenLocal

To build api Javadoc (results will be in `build/api`):

	./gradlew api

To build reference documentation (results will be in `build/site`):

	./gradlew antora

To build complete distribution including `-dist`, `-docs`, and `-schema` zip files (results will be in `build/distributions`)

	./gradlew dist

(Please make sure that you have Sonar running, e.g., on localhost port 9000)


# Using Eclipse

To generate Eclipse metadata (.classpath and .project files), do the following:

	./gradlew eclipse

Once complete, you may then import the projects into Eclipse as usual:

*File -> Import -> Existing projects into workspace*

Browse to the *'spring-amqp'* root directory. All projects should import free of errors.

# Using Spring Tools

Using the STS Gradle Support, you can directly import Gradle projects without having to generate Eclipse metadata first.
Please see the [Spring Tools Home Page](https://spring.io/tools).

1. Select *File -> Import -> Existing Gradle Project*
2. Browse to the Spring AMQP Root Folder
3. Click on **Finish**

# Using IntelliJ IDEA

To generate IDEA metadata (.iml and .ipr files), do the following:

    ./gradlew idea

## Changelog

Lists of issues addressed per release can be found in [GitHub](https://github.com/spring-projects/spring-amqp/releases).

## Additional Resources

* [Spring AMQP Homepage](https://spring.io/projects/spring-amqp)
* [Spring AMQP Source](https://github.com/SpringSource/spring-amqp)
* [Spring AMQP Samples](https://github.com/SpringSource/spring-amqp-samples)

# Contributing to Spring AMQP

Contributions are welcome!
Please read the [Contributor Guidelines](CONTRIBUTING.md) before opening an issue or a pull request: they cover code style, commit messages, the Developer Certificate of Origin, and the build commands.

If you already have a fix or an idea worked out, open a pull request directly: there is no need to create an issue first just so it can be closed by that pull request.

# License

Spring AMQP is released under the terms of the Apache Software License Version 2.0 (see [LICENSE](LICENSE)).
