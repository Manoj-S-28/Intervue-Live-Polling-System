import mongoose from "mongoose";

export async function connectMongo(uri, dbName) {
  if (!uri) return false;
  await mongoose.connect(uri, { dbName });
  return true;
}

export function isMongoReady() {
  return mongoose.connection.readyState === 1;
}
