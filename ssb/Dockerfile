FROM debian:bookworm-20261104-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential cmake git ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# Repo không có bản release nên ghim theo commit để tái lập được
RUN git clone https://github.com/eyalroz/ssb-dbgen.git /opt/ssb-dbgen \
 && cd /opt/ssb-dbgen \
 && git checkout ae1e254aa4d603d8ef1f44078e5abed011634b23 \
 && cmake -B build \
 && cmake --build build

# Sinh SSB vào /data/sf<SF>, ví dụ: docker compose run --rm ssb-dbgen 1
COPY generate.sh /usr/local/bin/generate.sh
RUN chmod +x /usr/local/bin/generate.sh
ENTRYPOINT ["/usr/local/bin/generate.sh"]
