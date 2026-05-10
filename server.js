require('dotenv').config();

const express = require('express');
const { Pool } = require('pg');

const app = express();

app.use(express.json());

const pool = new Pool({
  host: process.env.DB_HOST,
  port: process.env.DB_PORT,
  user: process.env.DB_USER,
  password: process.env.DB_PASSWORD,
  database: process.env.DB_NAME,
});

app.get('/messages', async (req, res) => {

  try {

    const result = await pool.query(
      'SELECT * FROM kafka_messages ORDER BY id DESC'
    );

    res.json(result.rows);

  } catch (error) {

    console.error(error);

    res.status(500).json({
      error: 'Erreur serveur',
    });
  }
});

app.get('/messages/:id', async (req, res) => {

  try {

    const { id } = req.params;

    const result = await pool.query(
      'SELECT * FROM kafka_messages WHERE id = $1',
      [id]
    );

    if (result.rows.length === 0) {

      return res.status(404).json({
        message: 'Message introuvable',
      });
    }

    res.json(result.rows[0]);

  } catch (error) {

    console.error(error);

    res.status(500).json({
      error: 'Erreur serveur',
    });
  }
});

const PORT = 3000;

app.listen(PORT, () => {
  console.log(`Serveur démarré sur le port ${PORT}`);
});