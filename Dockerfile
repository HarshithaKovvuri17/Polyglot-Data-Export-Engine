FROM node:18-slim AS builder
WORKDIR /app
COPY source_code/package*.json ./
RUN npm install
COPY source_code/ .

FROM node:18-slim
# Install any system dependencies if needed (none for now)
WORKDIR /app
COPY --from=builder /app ./
EXPOSE 8080
ENV NODE_ENV=production
CMD ["node", "server.js"]
