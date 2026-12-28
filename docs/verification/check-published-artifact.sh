#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"

version=$(sed -nE 's/^version = "([^"]+)".*/\1/p' build.gradle.kts | head -1)
if [[ -z "$version" ]]; then
  echo "could not read project version from build.gradle.kts" >&2
  exit 1
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/smq-published-artifact.XXXXXX")
trap 'rm -rf "$work"' EXIT

if [[ -n "${SMQ_CONSUMER_REPO:-}" ]]; then
  repo="$SMQ_CONSUMER_REPO"
  if [[ "$repo" != /* && "$repo" != *://* && "$repo" != file:* ]]; then
    repo=$(realpath -m "$root/$repo")
  fi
  version="${SMQ_CONSUMER_VERSION:-$version}"
else
  repo="$work/repo"
  mkdir -p "$repo"
  ./gradlew publishToMavenLocal -Dmaven.repo.local="$repo" --no-daemon --console=plain
  artifact="$repo/io/github/ppzxc/smq/$version/smq-$version.jar"
  if [[ ! -f "$artifact" ]]; then
    echo "publishToMavenLocal did not write $artifact" >&2
    find "$repo" -maxdepth 6 -type f >&2 || true
    exit 1
  fi
fi

write_consumer() {
  local dir="$1"
  local mode="$2"
  mkdir -p "$dir/src/main/java/consumer"
  cat > "$dir/settings.gradle.kts" <<'EOF'
rootProject.name = "smq-consumer"
EOF
  if [[ "$mode" == module ]]; then
    cat > "$dir/src/main/java/module-info.java" <<'EOF'
module consumer {
    requires io.github.ppzxc.smq;
}
EOF
    cat > "$dir/build.gradle.kts" <<EOF
plugins { application }

repositories {
    maven { url = uri("$repo") }
    mavenCentral()
}

dependencies { implementation("io.github.ppzxc:smq:$version") }

java {
    toolchain { languageVersion = JavaLanguageVersion.of(25) }
    modularity.inferModulePath = true
}

application {
    mainModule = "consumer"
    mainClass = "consumer.Main"
}

tasks.named<JavaExec>("run") {
    jvmArgs("--enable-native-access=org.xerial.sqlitejdbc")
}
EOF
  else
    cat > "$dir/build.gradle.kts" <<EOF
plugins { application }

repositories {
    maven { url = uri("$repo") }
    mavenCentral()
}

dependencies { implementation("io.github.ppzxc:smq:$version") }

java { toolchain { languageVersion = JavaLanguageVersion.of(25) } }

application { mainClass = "consumer.Main" }

tasks.named<JavaExec>("run") {
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}
EOF
  fi
  cat > "$dir/src/main/java/consumer/Main.java" <<'EOF'
package consumer;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.Smq;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Duration;

public final class Main {
    private Main() {}

    public static void main(final String[] args) throws InterruptedException, URISyntaxException {
        final Path database;
        database = Path.of(args[0]);
        try (Smq smq = Smq.sqlite(database).open()) {
            final var queue = smq.declare("orders", QueueOptions.defaults());
            queue.publish(OutgoingMessage.of("hello".getBytes(UTF_8)));
            final var chunk = queue.pull(10, Duration.ofSeconds(5));
            if (chunk.messages().size() != 1) {
                throw new IllegalStateException("expected one message: " + chunk.messages().size());
            }
            final String value;
            value = new String(chunk.messages().getFirst().payload().toByteArray(), UTF_8);
            if (!"hello".equals(value)) {
                throw new IllegalStateException("unexpected payload: " + value);
            }
            if (!queue.settle(chunk.ackAll()).allOk()) {
                throw new IllegalStateException("settlement failed");
            }
            System.out.println("SMQ_JAR "
                    + Path.of(Smq.class.getProtectionDomain().getCodeSource().getLocation().toURI()));
            System.out.println("CONSUMED " + value);
        }
    }
}
EOF
}

artifact_report=${SMQ_ARTIFACT_REPORT:-}
if [[ -n "$artifact_report" ]]; then
  mkdir -p "$(dirname "$artifact_report")"
  : > "$artifact_report"
fi

for mode in classpath module; do
  dir="$work/$mode"
  write_consumer "$dir" "$mode"
  output=$(./gradlew -p "$dir" run --args="\"$work/$mode.db\"" --no-daemon --console=plain)
  printf '%s\n' "$output"
  if ! grep -q "CONSUMED hello" <<<"$output"; then
    echo "$mode consumer did not print CONSUMED hello" >&2
    exit 1
  fi
  jar_path=$(sed -n 's/^SMQ_JAR //p' <<<"$output" | tail -1)
  if [[ -z "$jar_path" || ! -f "$jar_path" ]]; then
    echo "$mode consumer did not report a readable smq JAR path: $jar_path" >&2
    exit 1
  fi
  sha256=$(sha256sum <"$jar_path" | awk '{print $1}')
  line="mode=$mode version=$version sha256=$sha256 jar=$jar_path"
  printf '%s\n' "$line"
  if [[ -n "$artifact_report" ]]; then
    printf '%s\n' "$line" >> "$artifact_report"
  fi
done

echo "Published artifact consumer check passed for version $version"
