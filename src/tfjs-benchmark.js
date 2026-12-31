export const LETTERS = 'abcdefghijklmnopqrstuvwxyz'
export const START_TOKEN = LETTERS.length
export const END_TOKEN = LETTERS.length + 1
export const VOCAB_SIZE = LETTERS.length + 2
const LATENT_SIZES = [16, 24, 32, 48]

export function buildRandomTfjsModel(tf) {
  const latentSize =
    LATENT_SIZES[Math.floor(Math.random() * LATENT_SIZES.length)]
  const encoderInput = tf.input({ shape: [null, VOCAB_SIZE], name: 'encoder_input' })
  const encoder = tf.layers.lstm({
    units: latentSize,
    returnState: true,
    name: 'encoder_lstm',
  })
  const [, encoderHiddenState, encoderCellState] = encoder.apply(encoderInput)
  const decoderInput = tf.input({ shape: [null, VOCAB_SIZE], name: 'decoder_input' })
  const decoder = tf.layers.lstm({
    units: latentSize,
    returnSequences: true,
    name: 'decoder_lstm',
  })
  const decodedSequence = decoder.apply(decoderInput, {
    initialState: [encoderHiddenState, encoderCellState],
  })
  const output = tf.layers
    .dense({ units: VOCAB_SIZE, activation: 'softmax', name: 'character_output' })
    .apply(decodedSequence)
  const model = tf.model({
    inputs: [encoderInput, decoderInput],
    outputs: output,
  })

  model.compile({
    optimizer: 'adam',
    loss: 'categoricalCrossentropy',
    metrics: ['accuracy'],
  })

  return {
    model,
    latentSize,
    architecture: `LSTM encoder (${latentSize}) → LSTM decoder (${latentSize}) → Dense (${VOCAB_SIZE})`,
  }
}

export function tokenizeWord(word) {
  return [...word.toLowerCase()]
    .filter((character) => LETTERS.includes(character))
    .map((character) => LETTERS.indexOf(character))
}

export function createTrainingSequences(word) {
  const characters = tokenizeWord(word)

  return {
    encoder: [...characters, END_TOKEN],
    decoderInput: [START_TOKEN, ...characters],
    target: [...characters, END_TOKEN],
  }
}

export function oneHotEncode(tokens) {
  return tokens.map((token) => {
    const vector = new Array(VOCAB_SIZE).fill(0)
    vector[token] = 1
    return vector
  })
}

export function decodeTokens(tokens) {
  return tokens
    .filter((token) => token >= 0 && token < LETTERS.length)
    .map((token) => LETTERS[token])
    .join('')
}
