#!/usr/bin/env bash
set -euo pipefail
repo=$HOME/.m2/repository
sdk="$repo/com/ibm/mq/com.ibm.mq.allclient/9.4.4.0/com.ibm.mq.allclient-9.4.4.0.jar:$repo/javax/jms/javax.jms-api/2.0.1/javax.jms-api-2.0.1.jar:$repo/org/json/json/20250517/json-20250517.jar"
for lib in bcprov bcpkix bcutil; do
    sdk="$sdk:$repo/org/bouncycastle/$lib-jdk18on/1.81/$lib-jdk18on-1.81.jar"
done
jar=${1:?candidate JAR}
shift
python3 tests/ibm-mq-jms-native.py --sdk-classpath "$sdk" --jdk "${JAVA_HOME:-$(/usr/libexec/java_home)}" --workspace-jar "$jar" "$@"
