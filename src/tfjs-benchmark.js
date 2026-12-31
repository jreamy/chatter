const HIDDEN_UNITS = [8, 16, 24, 32]
const ACTIVATIONS = ['relu', 'tanh']

export function buildRandomTfjsModel(tf, inputSize, classCount) {
  const model = tf.sequential()
  const hiddenLayerCount = 1 + Math.floor(Math.random() * 3)
  const architecture = []

  for (let index = 0; index < hiddenLayerCount; index += 1) {
    const units = HIDDEN_UNITS[Math.floor(Math.random() * HIDDEN_UNITS.length)]
    const activation =
      ACTIVATIONS[Math.floor(Math.random() * ACTIVATIONS.length)]

    model.add(
      tf.layers.dense({
        units,
        activation,
        ...(index === 0 ? { inputShape: [inputSize] } : {}),
      }),
    )
    architecture.push(`${units} ${activation}`)
  }

  model.add(
    tf.layers.dense({
      units: classCount,
      activation: 'softmax',
    }),
  )
  model.compile({
    optimizer: 'adam',
    loss: 'sparseCategoricalCrossentropy',
    metrics: ['accuracy'],
  })

  return { model, architecture: architecture.join(' → ') }
}

export function encodeWord(word) {
  const features = new Array(27).fill(0)
  const letters = word.toLowerCase().replace(/[^a-z]/g, '')

  for (const letter of letters) {
    features[letter.charCodeAt(0) - 97] += 1
  }
  for (let index = 0; index < 26; index += 1) {
    features[index] /= Math.max(letters.length, 1)
  }
  features[26] = Math.min(letters.length, 20) / 20

  return features
}

export function getWordLengthClass(word) {
  const length = word.replace(/[^a-z]/gi, '').length
  if (length <= 4) return 0
  if (length <= 7) return 1
  return 2
}

export const WORD_LENGTH_CLASSES = ['short (1–4)', 'medium (5–7)', 'long (8+)']
