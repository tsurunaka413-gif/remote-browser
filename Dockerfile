# Playwright 公式イメージには Chromium と依存ライブラリが同梱されている
# バージョンは package.json の playwright と揃えること
FROM mcr.microsoft.com/playwright:v1.65.1-jammy

WORKDIR /app
ENV NODE_ENV=production
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
# Render free は 512MB RAM のため、Chromium の /dev/shm 使用を避ける (server.js の起動引数でも指定済み)

COPY package.json package-lock.json* ./
RUN npm ci --omit=dev || npm install --omit=dev

COPY server.js ./
COPY public ./public

# Render は PORT 環境変数を渡す (server.js が読む)。無い場合の既定は 3000
EXPOSE 3000
CMD ["node", "server.js"]
