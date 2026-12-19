FROM node:24-alpine
WORKDIR /app
ENV NODE_ENV=production
COPY package.json server.js engine.js index.html style.css game.js config.js ./
EXPOSE 8080
CMD ["node", "server.js"]
