import mongoose from "mongoose";
import { TxWitness } from "./prover.js";
const txSchema = new mongoose.Schema({
  msg: { type: String, required: true },
  pkx: { type: String, required: true },
  pky: { type: String, required: true },
  sigx: { type: String, required: true },
  sigy: { type: String, required: true },
  sigr: { type: String, required: true },
});

const commitSchema = new mongoose.Schema({
  key: { type: String, required: true },
  items: { type: [txSchema], default: [] }, // List of objects
});

// Add index on key field for fast lookups
commitSchema.index({ key: 1 });

export const CommitModel = mongoose.model("Commit", commitSchema);

// Ensure indexes exist on existing collections - check and create if needed
const ensureIndexes = async () => {
  try {
    const collection = CommitModel.collection;
    const indexes = await collection.indexes();
    const keyIndexExists = indexes.some(
      (index) => index.key && index.key.key === 1
    );

    if (!keyIndexExists) {
      console.log("Creating index on key field for existing database...");
      await collection.createIndex({ key: 1 });
      console.log("Index on key field created successfully");
    } else {
      console.log("Index on key field already exists");
    }
  } catch (error) {
    console.error("Error ensuring indexes:", error);
  }
};

// Export function to be called after MongoDB connection
export { ensureIndexes };

export class TxStateManager {
  currentUncommitMerkleRoot: string;
  uncommittedTxs: TxWitness[];
  preemptcounter: number;

  constructor(merkleRootHexString: string) {
    this.currentUncommitMerkleRoot = merkleRootHexString;
    this.uncommittedTxs = [];
    this.preemptcounter = 0;
  }

  async getTxFromCommit(key: string): Promise<TxWitness[]> {
    try {
      const commit = await CommitModel.findOne({ key });
      if (commit) {
        console.info(
          `replay uncommitted transactions for commit ${key}: total ${commit.items.length}`
        );
        return commit.items.map((x) => {
          return {
            msg: x.msg,
            pkx: x.pkx,
            pky: x.pky,
            sigx: x.sigx,
            sigy: x.sigy,
            sigr: x.sigr,
          };
        });
      } else {
        console.info(`non transactions recorded for commit ${key}`);
        return [];
      }
    } catch (error) {
      console.info(`non transactions recorded for commit ${key}`);
      return [];
    }
  }

  async moveToCommit(key: string) {
    this.currentUncommitMerkleRoot = key;
    this.preemptcounter = 0;
    try {
      await CommitModel.findOneAndUpdate(
        {
          key: key,
        },
        {
          key: key,
          items: [],
        },
        {
          upsert: true,
        }
      );
    } catch (error) {
      console.info(`fatal: clear commits should not fail`);
      process.exit(1);
    }
  }

  async insertTxIntoCommit(tx: TxWitness): Promise<boolean> {
    const counter = this.preemptcounter;
    const key = this.currentUncommitMerkleRoot;
    this.preemptcounter += 1;
    try {
      console.log(`Inserting tx into bundle with key: ${key}`);

      // Try atomic push only if position doesn't exist
      const result = await CommitModel.updateOne(
        { key, [`items.${counter}`]: { $exists: false } },
        { $push: { items: tx } },
        { upsert: true }
      );

      if (result.modifiedCount === 0) {
        // Position already exists; verify it matches
        const existing = await CommitModel.findOne(
          { key },
          { [`items.${counter}`]: 1, _id: 0 }
        );
        if (!existing || !existing.items || !existing.items[counter]) {
          throw new Error("Commit state mismatch: expected existing item");
        }
        const trackedTx = existing.items[counter] as TxWitness;
        console.assert(
          tx.sigx === trackedTx.sigx,
          "sigx mismatch in commit log"
        );
        return true; // already tracked
      }

      return false; // new tx inserted
    } catch (error) {
      console.error("Error inserting tx into current bundle:", error);
      throw error;
    }
  }
}
