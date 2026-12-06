FROM gcc:13
RUN command -v python3 >/dev/null || (apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*)
WORKDIR /app
COPY . .
CMD ["make", "clean", "test"]
