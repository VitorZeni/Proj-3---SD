"""
TRABALHO 3 - REPLICAÇÃO DE DADOS, ELEIÇÃO E TOLERÂNCIA A FALHAS (gRPC, MODELO PULL)
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Acesso ao SQLite (adaptado do abrir_banco() do Projeto 2). Cada nó tem o seu próprio banco.
"""

import os
import sqlite3
from contextlib import contextmanager

def conectar(caminho):
    """Abre a conexão que o nó mantém durante toda a execução.

    No Projeto 2 cada operação abria e fechava a conexão. Aqui isso custava cerca de 90 ms por
    gravação em HD, o suficiente para os votos chegarem depois do prazo e nenhuma eleição terminar.
    Com a conexão persistente e o modo WAL, cada commit faz um único fsync (cerca de 25 ms em HD).
    synchronous=FULL mantém a garantia: o commit só retorna depois que os dados estão no disco.
    """
    os.makedirs(os.path.dirname(caminho), exist_ok=True)
    conexao = sqlite3.connect(caminho, timeout=10, check_same_thread=False)
    conexao.row_factory = sqlite3.Row
    conexao.execute('PRAGMA journal_mode=WAL')
    conexao.execute('PRAGMA synchronous=FULL')
    return conexao

@contextmanager
def transacao(conexao, trava):
    """Executa uma transação na conexão compartilhada, confirmando ao final (ou desfazendo em erro)."""
    with trava:   # Uma thread por vez usa a conexão
        try:
            yield conexao
            conexao.commit()
        except Exception:
            conexao.rollback()
            raise
