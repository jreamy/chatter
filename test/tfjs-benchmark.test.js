import assert from 'node:assert/strict'
import { test } from 'node:test'
import * as tf from '@tensorflow/tfjs'
import {
  buildRandomTfjsModel,
  createTrainingSequences,
  oneHotEncode,
} from '../src/tfjs-benchmark.js'

test('LSTM autoencoder accepts independent variable input and output lengths', async () => {
  await tf.ready()
  const { model } = buildRandomTfjsModel(tf)
  const inputWord = createTrainingSequences('cat')
  const outputWord = createTrainingSequences('mountains')
  const encoderInput = tf.tensor3d([oneHotEncode(inputWord.encoder)])
  const decoderInput = tf.zeros([1, outputWord.target.length, 1])

  try {
    const trainingEncoder = tf.tensor3d([
      oneHotEncode(inputWord.encoder),
    ])
    const trainingDecoder = tf.zeros([1, outputWord.target.length, 1])
    const trainingTarget = tf.tensor3d([oneHotEncode(outputWord.target)])
    try {
      await model.fit([trainingEncoder, trainingDecoder], trainingTarget, {
        epochs: 1,
        verbose: 0,
      })
    } finally {
      trainingEncoder.dispose()
      trainingDecoder.dispose()
      trainingTarget.dispose()
    }

    const prediction = model.predict([encoderInput, decoderInput])
    try {
      assert.deepEqual(prediction.shape, [1, outputWord.target.length, 27])
    } finally {
      prediction.dispose()
    }

    assert.deepEqual(model.inputs[0].shape, [null, null, 27])
    assert.deepEqual(model.inputs[1].shape, [null, null, 1])
    assert.deepEqual(model.outputs[0].shape, [null, null, 27])
    assert.equal(
      model.layers.find((layer) => layer.name === 'decoder_lstm').getWeights()[0]
        .shape[0],
      1,
    )
  } finally {
    encoderInput.dispose()
    decoderInput.dispose()
    model.dispose()
  }
})
