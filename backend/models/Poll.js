import mongoose from "mongoose";

const OptionSchema = new mongoose.Schema(
  { id: String, text: String, votes: { type: Number, default: 0 }, isCorrect: { type: Boolean, default: false } },
  { _id: false }
);

const PollSchema = new mongoose.Schema(
  {
    question: { type: String, required: true },
    options: { type: [OptionSchema], default: [] },
    startedAt: Number,
    endedAt: Number,
    timeLimit: Number,
    status: { type: String, enum: ["running", "closed"], index: true }
  },
  { timestamps: true }
);

export const Poll = mongoose.models.Poll || mongoose.model("Poll", PollSchema);
