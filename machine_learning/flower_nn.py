import numpy as np


class NeuralNetwork:
    """
    Fully-connected neural network from scratch using only NumPy.

    Architecture:
        Input (input_size) → Hidden1 (hidden1_size, ReLU) → Hidden2 (hidden2_size, ReLU) → Output (output_size, Softmax)

    Weight shapes:
        W1: (hidden1_size, input_size)   — each hidden1 neuron has one weight per input
        W2: (hidden2_size, hidden1_size) — each hidden2 neuron has one weight per hidden1 neuron
        W3: (output_size, hidden2_size)  — each output neuron has one weight per hidden2 neuron
    """

    def __init__(self, input_size, hidden1_size, hidden2_size, output_size):
        # Weights scaled by 0.01 to keep initial activations small and avoid overflow
        self.W1 = np.random.randn(hidden1_size, input_size) * 0.01     # (8, 12288)
        self.b1 = np.zeros((hidden1_size, 1))                          # (8, 1)
        self.W2 = np.random.randn(hidden2_size, hidden1_size) * 0.01   # (5, 8)
        self.b2 = np.zeros((hidden2_size, 1))                          # (5, 1)
        self.W3 = np.random.randn(output_size, hidden2_size) * 0.01    # (102, 5)
        self.b3 = np.zeros((output_size, 1))                           # (102, 1)
        self.learning_rate = 0.001

    def relu(self, z):
        """
        ReLU activation: max(0, z)
        - If z > 0: pass through unchanged
        - If z <= 0: output 0 (neuron is "dead" for this input)
        """
        return np.maximum(0, z)

    def relu_derivative(self, z):
        """
        ReLU derivative:
        - If z > 0: derivative = 1 (gradient flows through)
        - If z <= 0: derivative = 0 (gradient is blocked)
        """
        return (z > 0).astype(float)

    def softmax(self, z):
        """
        Softmax: e^z_i / sum(e^z_k)
        Converts raw scores into probabilities that sum to 1.
        Subtracting max(z) prevents overflow without changing the result.
        """
        exp_z = np.exp(z - np.max(z))
        return exp_z / np.sum(exp_z)

    def cross_entropy_loss(self, prediction, label):
        """
        Cross-entropy loss: L = -sum(Y_i * log(A3_i))
        Since Y is one-hot, this simplifies to: L = -log(predicted probability of correct class)
        Clip prediction to avoid log(0) = -inf.
        """
        return -np.sum(label * np.log(np.clip(prediction, 1e-12, 1.0)))

    def forward(self, X):
        """
        Forward pass — compute prediction from input.

        X shape: (input_size, 1)  — a single flattened image as a column vector

        Z = W · A_prev + b   (weighted sum)
        A = activation(Z)    (non-linearity)

        All intermediate values stored on self for use in backward pass.
        """
        self.X = X

        # Layer 1: Input → Hidden1
        # Z1 = (8, 12288) @ (12288, 1) + (8, 1) = (8, 1)
        self.Z1 = self.W1 @ X + self.b1
        self.A1 = self.relu(self.Z1)

        # Layer 2: Hidden1 → Hidden2
        # Z2 = (5, 8) @ (8, 1) + (5, 1) = (5, 1)
        self.Z2 = self.W2 @ self.A1 + self.b2
        self.A2 = self.relu(self.Z2)

        # Layer 3: Hidden2 → Output
        # Z3 = (102, 5) @ (5, 1) + (102, 1) = (102, 1)
        self.Z3 = self.W3 @ self.A2 + self.b3
        self.A3 = self.softmax(self.Z3)

        return self.A3

    def backward(self, Y):
        """
        Backward pass — compute gradients using the chain rule, then update weights.

        Y shape: (output_size, 1) — one-hot encoded true label

        The chain rule works right-to-left through the network:
            dL/dW1 = dL/dA3 · dA3/dZ3 · dZ3/dA2 · dA2/dZ2 · dZ2/dA1 · dA1/dZ1 · dZ1/dW1

        At each layer we compute:
            dZ = error_from_above ⊙ activation_derivative(Z)
            dW = dZ · A_prev^T
            db = dZ
            propagate = W^T · dZ   (send error to previous layer)
        """

        # ── Output layer ──
        # For softmax + cross-entropy, the combined derivative simplifies to: A3 - Y
        # dZ3_i = A3_i - Y_i
        #   positive → network predicted too high for this class → push down
        #   negative → network predicted too low → push up
        dZ3 = self.A3 - Y                           # (102, 1)

        # dW3 = dZ3 · A2^T — how much each W3 weight contributed to the error
        # Each element: dW3[i,j] = dZ3[i] * A2[j]
        dW3 = dZ3 @ self.A2.T                       # (102, 5)

        # db3 = dZ3 — since ∂Z3/∂b3 = 1
        db3 = dZ3                                    # (102, 1)

        # ── Hidden layer 2 ──
        # Send error backward through W3 (transpose reverses the forward direction)
        # dA2 = W3^T · dZ3
        dA2 = self.W3.T @ dZ3                       # (5, 1)

        # Gate by ReLU derivative: if Z2 was <= 0, that neuron was dead, no gradient flows
        # dZ2 = dA2 ⊙ ReLU'(Z2)
        dZ2 = dA2 * self.relu_derivative(self.Z2)   # (5, 1)

        # dW2 = dZ2 · A1^T
        dW2 = dZ2 @ self.A1.T                       # (5, 8)

        # db2 = dZ2
        db2 = dZ2                                    # (5, 1)

        # ── Hidden layer 1 ──
        # Send error backward through W2
        # dA1 = W2^T · dZ2
        dA1 = self.W2.T @ dZ2                       # (8, 1)

        # Gate by ReLU derivative
        # dZ1 = dA1 ⊙ ReLU'(Z1)
        dZ1 = dA1 * self.relu_derivative(self.Z1)   # (8, 1)

        # dW1 = dZ1 · X^T
        dW1 = dZ1 @ self.X.T                        # (8, 12288)

        # db1 = dZ1
        db1 = dZ1                                    # (8, 1)

        # ── Update all weights: W = W - learning_rate * dW ──
        # Move each weight in the direction that reduces the loss
        self.W3 -= self.learning_rate * dW3
        self.b3 -= self.learning_rate * db3
        self.W2 -= self.learning_rate * dW2
        self.b2 -= self.learning_rate * db2
        self.W1 -= self.learning_rate * dW1
        self.b1 -= self.learning_rate * db1

    def train(self, images, labels, epochs=100):
        """
        Train the network on the full dataset for multiple epochs.

        images: list/array of images, each (64, 64, 3)
        labels: list/array of integer labels (0-101)
        epochs: number of full passes through the dataset
        """
        num_samples = len(images)

        for epoch in range(epochs):
            total_loss = 0.0
            correct = 0

            for i in range(num_samples):
                # Flatten image to column vector and normalize pixel values to 0-1
                X = np.array(images[i]).reshape(-1, 1) / 255.0   # (12288, 1)

                # One-hot encode the label
                Y = np.zeros((self.W3.shape[0], 1))              # (102, 1)
                Y[labels[i]] = 1.0

                # Forward pass: compute prediction
                prediction = self.forward(X)

                # Compute loss for monitoring
                loss = self.cross_entropy_loss(prediction, Y)
                total_loss += loss

                # Track accuracy
                if np.argmax(prediction) == labels[i]:
                    correct += 1

                # Backward pass: compute gradients and update weights
                self.backward(Y)

            avg_loss = total_loss / num_samples
            accuracy = correct / num_samples * 100
            print(f"Epoch {epoch + 1}/{epochs} — Loss: {avg_loss:.4f} — Accuracy: {accuracy:.2f}%")

    def predict(self, image):
        """
        Predict the class of a single image.

        image: a (64, 64, 3) image array
        Returns: predicted class index (0-101)
        """
        X = np.array(image).reshape(-1, 1) / 255.0
        prediction = self.forward(X)
        return np.argmax(prediction)


if __name__ == "__main__":
    nn = NeuralNetwork(input_size=12288, hidden1_size=8, hidden2_size=5, output_size=102)

    # Test forward pass with a random fake image
    fake_image = np.random.randint(0, 256, (64, 64, 3))
    prediction = nn.predict(fake_image)
    print(f"Predicted class: {prediction}")
    print(f"Probabilities sum: {np.sum(nn.A3):.6f}")  # should be ~1.0
