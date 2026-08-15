from sentence_transformers import SentenceTransformer

# First run downloades the model (~90MB) and caches it locally -
# subsequent runs load instantly from cache 
model = SentenceTransformer('all-MiniLM-L6-v2')

sentences = [
    "The agent searched the documentation for API details",
    "The agent looked up docs to find API information",  # similar meaning, different words
    "The weather today is sunny and warm",  # unrelated
]

embeddings = model.encode(sentences)

print(f"Embedding shape: {embeddings.shape}")  # should be (3, 384)
print(f"First few values of embedding 1: {embeddings[0][:5]}")

# Compute cosine similarity manually to prove the "semantic" claim
import numpy as np

def cosine_similarity(a, b):
    return np.dot(a, b) / (np.linalg.norm(a) * np.linalg.norm(b))

sim_similar = cosine_similarity(embeddings[0], embeddings[1])
sim_different = cosine_similarity(embeddings[0], embeddings[2])

print(f"Similarity (similar meaning sentences): {sim_similar:.4f}")
print(f"Similarity (unrelated sentences): {sim_different:.4f}")
